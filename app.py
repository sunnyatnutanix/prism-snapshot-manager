import time
import requests
import urllib3
from flask import Flask, request, jsonify, render_template
from flask_sqlalchemy import SQLAlchemy
from apscheduler.schedulers.background import BackgroundScheduler

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

app = Flask(__name__)
app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:////app/data/app.db'
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False
db = SQLAlchemy(app)

# --- Database Models ---
class Cluster(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    ip = db.Column(db.String(50), nullable=False, unique=True)
    username = db.Column(db.String(50), nullable=False)
    password = db.Column(db.String(100), nullable=False)
    name = db.Column(db.String(100))
    num_nodes = db.Column(db.Integer)
    storage_capacity = db.Column(db.BigInteger)
    storage_usage = db.Column(db.BigInteger)
    memory_usage = db.Column(db.BigInteger)
    cpu_usage_ppm = db.Column(db.Integer)
    hardware_summary = db.Column(db.String(255))
    pds = db.relationship('ProtectionDomain', backref='cluster', cascade='all, delete-orphan')

class ProtectionDomain(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    cluster_id = db.Column(db.Integer, db.ForeignKey('cluster.id'), nullable=False)
    name = db.Column(db.String(100), nullable=False)
    created_time = db.Column(db.BigInteger, default=0)
    size_bytes = db.Column(db.BigInteger, default=0)

class SnapshotDescription(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    snapshot_id = db.Column(db.String(100), nullable=False, unique=True)
    description = db.Column(db.String(255), nullable=False)

class Setting(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    key = db.Column(db.String(50), unique=True, nullable=False)
    value = db.Column(db.String(50), nullable=False)

with app.app_context():
    db.create_all()
    if not Setting.query.filter_by(key='sync_interval').first():
        db.session.add(Setting(key='sync_interval', value='30'))
        db.session.commit()

# --- Helper Functions ---
def api_request(ip, user, pw, method, endpoint, json_data=None):
    url = f"https://{ip}:9440/PrismGateway/services/rest/v2.0/{endpoint}"
    auth = (user, pw)
    headers = {'Content-Type': 'application/json'}
    try:
        if method == "GET":
            res = requests.get(url, auth=auth, verify=False, timeout=20)
        elif method == "POST":
            res = requests.post(url, auth=auth, json=json_data or {}, headers=headers, verify=False, timeout=20)
        elif method == "DELETE":
            res = requests.delete(url, auth=auth, verify=False, timeout=20)
        res.raise_for_status()
        return res.json() if res.content else {"status": "success"}, None
    except Exception as e:
        return None, str(e)

# --- Background Task (Sync PDs) ---
def sync_job():
    with app.app_context():
        clusters = Cluster.query.all()
        for c in clusters:
            pd_data, err = api_request(c.ip, c.username, c.password, "GET", "protection_domains")
            if err: continue
            
            api_pd_names = [p.get('name') for p in pd_data.get('entities', []) if p.get('name')]
            ProtectionDomain.query.filter(ProtectionDomain.cluster_id == c.id, ProtectionDomain.name.notin_(api_pd_names)).delete()
            
            for pd_name in api_pd_names:
                pd_obj = ProtectionDomain.query.filter_by(cluster_id=c.id, name=pd_name).first()
                if not pd_obj:
                    pd_obj = ProtectionDomain(cluster_id=c.id, name=pd_name)
                    db.session.add(pd_obj)
                
                snap_data, _ = api_request(c.ip, c.username, c.password, "GET", f"protection_domains/{pd_name}/dr_snapshots")
                if snap_data:
                    snaps = snap_data.get('entities', [])
                    if snaps:
                        # Corrected JSON Keys here
                        pd_obj.size_bytes = sum([(s.get('exclusive_usage_in_bytes') or 0) for s in snaps])
                        times = [s.get('snapshot_create_time_usecs', 0) for s in snaps if s.get('snapshot_create_time_usecs')]
                        pd_obj.created_time = min(times) if times else 0
                    else:
                        pd_obj.size_bytes = 0
                        pd_obj.created_time = 0

        db.session.commit()

scheduler = BackgroundScheduler()
scheduler.add_job(func=sync_job, trigger="interval", minutes=30, id='sync_pds')
scheduler.start()

def update_scheduler_interval():
    with app.app_context():
        val = Setting.query.filter_by(key='sync_interval').first().value
        scheduler.reschedule_job('sync_pds', trigger='interval', minutes=int(val))

# --- Routes ---
@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/clusters', methods=['GET', 'POST'])
def manage_clusters():
    if request.method == 'POST':
        data = request.json
        ip, user, pw = data['ip'], data['username'], data['password']
        
        stats_data, err = api_request(ip, user, pw, "GET", "cluster")
        if err: return jsonify({"error": "Failed to connect: " + err}), 400
        
        cluster_name = stats_data.get('name', 'Unknown')
        num_nodes = stats_data.get('num_nodes', 0)
        hw = stats_data.get('cluster_arch', 'Unknown')
        stats = stats_data.get('stats', {})
        
        c = Cluster.query.filter_by(ip=ip).first()
        if not c: c = Cluster(ip=ip)
        
        c.username = user
        c.password = pw
        c.name = cluster_name
        c.num_nodes = num_nodes
        c.hardware_summary = hw
        c.storage_capacity = stats.get('storage_capacity_bytes', 0)
        c.storage_usage = stats.get('storage_usage_bytes', 0)
        c.memory_usage = stats.get('hypervisor.memory_usage_ppm:', 0)
        c.cpu_usage_ppm = stats.get('hypervisor_cpu_usage_ppm', 0)
        
        db.session.add(c)
        db.session.commit()
        
        scheduler.add_job(func=sync_job, trigger='date', run_date=None) 
        
        return jsonify({"message": "Cluster registered successfully."})

    clusters = Cluster.query.all()
    return jsonify([{
        "id": c.id, "ip": c.ip, "name": c.name, "num_nodes": c.num_nodes,
        "storage_capacity": c.storage_capacity, "storage_usage": c.storage_usage,
        "memory_usage": c.memory_usage, "cpu_usage_ppm": c.cpu_usage_ppm, "hardware_summary": c.hardware_summary
    } for c in clusters])

@app.route('/api/clusters/<int:cid>', methods=['DELETE'])
def unregister_cluster(cid):
    c = Cluster.query.get(cid)
    if c:
        db.session.delete(c)
        db.session.commit()
    return jsonify({"message": "Cluster unregistered."})

@app.route('/api/clusters/<int:cid>/pds', methods=['GET'])
def get_pds(cid):
    pds = ProtectionDomain.query.filter_by(cluster_id=cid).all()
    return jsonify([{
        "id": p.id, "name": p.name, "created_time": p.created_time, "size_bytes": p.size_bytes
    } for p in pds])

@app.route('/api/clusters/<int:cid>/pds/<pd_name>/snapshots', methods=['GET'])
def list_snapshots(cid, pd_name):
    c = Cluster.query.get(cid)
    data, err = api_request(c.ip, c.username, c.password, "GET", f"protection_domains/{pd_name}/dr_snapshots")
    if err: return jsonify({"error": err}), 500
    
    descriptions = {d.snapshot_id: d.description for d in SnapshotDescription.query.all()}
    snapshots = []
    
    for snap in data.get('entities', []):
        snap_id = str(snap.get('snapshot_id'))
        snapshots.append({
            "snapshot_id": snap_id,
            # Corrected JSON Keys here
            "create_time": snap.get('snapshot_create_time_usecs'),
            "reclaimable_space": snap.get('exclusive_usage_in_bytes', 0),
            "expiry_time": snap.get('snapshot_expiry_time_usecs'),
            "description": descriptions.get(snap_id, "")
        })
    return jsonify(snapshots)

@app.route('/api/settings', methods=['GET', 'POST'])
def manage_settings():
    if request.method == 'POST':
        interval = request.json.get('sync_interval')
        s = Setting.query.filter_by(key='sync_interval').first()
        s.value = str(interval)
        db.session.commit()
        update_scheduler_interval()
        return jsonify({"message": "Settings updated."})
    
    val = Setting.query.filter_by(key='sync_interval').first().value
    return jsonify({"sync_interval": val})

@app.route('/api/clusters/<int:cid>/pds/<pd_name>/snapshots', methods=['POST'])
def create_snapshot(cid, pd_name):
    c = Cluster.query.get(cid)
    desc = request.json.get('description', '')
    schedule_data, err = api_request(c.ip, c.username, c.password, "POST", f"protection_domains/{pd_name}/oob_schedules")
    if err: return jsonify({"error": err}), 500
    
    time.sleep(3) 
    data, err = api_request(c.ip, c.username, c.password, "GET", f"protection_domains/{pd_name}/dr_snapshots/?oob_schedule_ids={schedule_data.get('schedule_id')}")
    if err: return jsonify({"error": "Created, but failed to fetch ID."}), 200
    
    entities = data.get('entities', [])
    if entities and desc:
        snap_id = str(entities[0].get('snapshot_id'))
        db.session.add(SnapshotDescription(snapshot_id=snap_id, description=desc))
        db.session.commit()
    return jsonify({"message": "Snapshot created successfully."})

@app.route('/api/clusters/<int:cid>/snapshots/<snapshot_id>', methods=['DELETE'])
def delete_snapshot(cid, snapshot_id):
    c = Cluster.query.get(cid)
    _, err = api_request(c.ip, c.username, c.password, "DELETE", f"snapshots/{snapshot_id}")
    if err: return jsonify({"error": err}), 500
    db.session.query(SnapshotDescription).filter_by(snapshot_id=snapshot_id).delete()
    db.session.commit()
    return jsonify({"message": "Snapshot deleted."})

@app.route('/api/snapshots/<snapshot_id>/description', methods=['POST'])
def update_description(snapshot_id):
    desc_text = request.json.get('description', '')
    desc_obj = SnapshotDescription.query.filter_by(snapshot_id=snapshot_id).first()
    if desc_obj: desc_obj.description = desc_text
    else: db.session.add(SnapshotDescription(snapshot_id=snapshot_id, description=desc_text))
    db.session.commit()
    return jsonify({"message": "Description updated."})

@app.route('/api/sync', methods=['POST'])
def trigger_sync():
    # Triggers the background sync job to run immediately
    scheduler.add_job(func=sync_job, trigger='date', run_date=None)
    return jsonify({"message": "Background sync triggered."})

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)
