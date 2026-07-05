import threading
import time
import random
import socket
import json
import sys

class KeyValueStore:
    def __init__(self):
        self.lock = threading.Lock()
        self.kv = {}

    def apply(self, command):
        with self.lock:
            parts = command.split()
            if not parts:
                return "Invalid Command"
            op = parts[0]
            if op == "PUT" and len(parts) >= 3:
                key, val = parts[1], parts[2]
                self.kv[key] = val
                return f"OK: {key}={val}"
            elif op == "GET" and len(parts) >= 2:
                key = parts[1]
                return self.kv.get(key, "Key Not Found")
        return "Invalid Command"


class RaftNode:
    def __init__(self, node_id, peers):
        self.node_id = node_id
        self.peers = peers
        self.port = peers[node_id]
        
        self.current_term = 0
        self.voted_for = None
        self.log = [{"term": 0, "command": "NOOP"}]
        
        self.commit_index = 0
        self.last_applied = 0
        
        self.next_index = {}
        self.match_index = {}
        
        self.role = 'Follower'
        self.leader_id = None
        
        self.lock = threading.Lock()
        self.kv_store = KeyValueStore()
        
        self.reset_election_timeout()
        
        self.server_thread = threading.Thread(target=self.run_server, daemon=True)
        self.server_thread.start()
        
        self.timer_thread = threading.Thread(target=self.leader_election_loop, daemon=True)
        self.timer_thread.start()

    def reset_election_timeout(self):
        self.election_timeout = random.uniform(1.5, 3.0)
        self.last_heartbeat_time = time.time()

    def transition_to_follower(self, term, leader_id=None):
        print(f"[Node {self.node_id}] Transitioning to Follower for Term {term}")
        self.role = 'Follower'
        self.current_term = term
        self.voted_for = None
        self.leader_id = leader_id
        self.reset_election_timeout()

    def transition_to_candidate(self):
        with self.lock:
            self.role = 'Candidate'
            self.current_term += 1
            self.voted_for = self.node_id
            self.leader_id = None
            self.reset_election_timeout()
            print(f"\n[Node {self.node_id}] Timeout met! Starting Election for Term {self.current_term}")
        
        threading.Thread(target=self.start_election, daemon=True).start()

    def start_election(self):
        votes_received = 1
        votes_lock = threading.Lock()
        
        with self.lock:
            term = self.current_term
            last_log_index = len(self.log) - 1
            last_log_term = self.log[last_log_index]["term"]

        def request_vote_from_peer(peer_id, peer_port):
            nonlocal votes_received
            req = {
                "type": "RequestVote",
                "term": term,
                "candidate_id": self.node_id,
                "last_log_index": last_log_index,
                "last_log_term": last_log_term
            }
            res = self.send_rpc(peer_port, req)
            if res and res.get("vote_granted"):
                with votes_lock:
                    votes_received += 1
                    if votes_received > (len(self.peers) // 2) and self.role == 'Candidate':
                        self.transition_to_leader()

        for peer_id, port in self.peers.items():
            if peer_id != self.node_id:
                threading.Thread(target=request_vote_from_peer, args=(peer_id, port), daemon=True).start()

    def transition_to_leader(self):
        self.role = 'Leader'
        self.leader_id = self.node_id
        print(f"👑 [Node {self.node_id}] Elected LEADER for Term {self.current_term} 👑")
        
        for peer_id in self.peers:
            if peer_id != self.node_id:
                self.next_index[peer_id] = len(self.log)
                self.match_index[peer_id] = 0
                
        threading.Thread(target=self.leader_heartbeat_loop, daemon=True).start()

    def leader_election_loop(self):
        while True:
            time.sleep(0.1)
            if self.role != 'Leader':
                if time.time() - self.last_heartbeat_time > self.election_timeout:
                    self.transition_to_candidate()

    def leader_heartbeat_loop(self):
        while self.role == 'Leader':
            self.broadcast_append_entries()
            time.sleep(0.5)

    def broadcast_append_entries(self):
        with self.lock:
            term = self.current_term
            commit_index = self.commit_index

        def replicate_to_peer(peer_id, peer_port):
            with self.lock:
                if self.role != 'Leader': return
                prev_log_index = self.next_index[peer_id] - 1
                prev_log_term = self.log[prev_log_index]["term"]
                entries = self.log[self.next_index[peer_id]:]

            req = {
                "type": "AppendEntries",
                "term": term,
                "leader_id": self.node_id,
                "prev_log_index": prev_log_index,
                "prev_log_term": prev_log_term,
                "entries": entries,
                "leader_commit": commit_index
            }
            
            res = self.send_rpc(peer_port, req)
            if res:
                with self.lock:
                    if res["term"] > self.current_term:
                        self.transition_to_follower(res["term"])
                        return
                    if self.role == 'Leader' and res["term"] == self.current_term:
                        if res["success"]:
                            self.match_index[peer_id] = prev_log_index + len(entries)
                            self.next_index[peer_id] = self.match_index[peer_id] + 1
                            self.update_leader_commit_index()
                        else:
                            self.next_index[peer_id] = max(1, self.next_index[peer_id] - 1)

        for peer_id, port in self.peers.items():
            if peer_id != self.node_id:
                threading.Thread(target=replicate_to_peer, args=(peer_id, port), daemon=True).start()

    def update_leader_commit_index(self):
        for N in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[N]["term"] == self.current_term:
                count = 1
                for peer_id in self.peers:
                    if peer_id != self.node_id and self.match_index.get(peer_id, 0) >= N:
                        count += 1
                if count > (len(self.peers) // 2):
                    self.commit_index = N
                    self.apply_logs()
                    break

    def apply_logs(self):
        while self.commit_index > self.last_applied:
            self.last_applied += 1
            cmd = self.log[self.last_applied]["command"]
            res = self.kv_store.apply(cmd)
            print(f"[Node {self.node_id}] Applied log index {self.last_applied}: '{cmd}' -> Result: {res}")

    def handle_rpc(self, data):
        msg_type = data.get("type")
        
        if msg_type in ["CLIENT_PUT", "CLIENT_GET"]:
            if self.role != 'Leader':
                return {"status": "REDIRECT", "leader_port": self.peers.get(self.leader_id) if self.leader_id else None}
            
            if msg_type == "CLIENT_GET":
                parts = data["command"].split()
                return {"status": "SUCCESS", "result": self.kv_store.apply(f"GET {parts[1]}")}
                
            if msg_type == "CLIENT_PUT":
                with self.lock:
                    self.log.append({"term": self.current_term, "command": data["command"]})
                    target_index = len(self.log) - 1
                
                while self.commit_index < target_index:
                    time.sleep(0.05)
                    if self.role != 'Leader':
                        return {"status": "LEADER_LOST"}
                return {"status": "SUCCESS", "result": f"Committed at index {target_index}"}

        if msg_type == "RequestVote":
            term = data["term"]
            candidate_id = data["candidate_id"]
            last_log_index = data["last_log_index"]
            last_log_term = data["last_log_term"]
            
            if term > self.current_term:
                self.transition_to_follower(term)
                
            vote_granted = False
            my_last_index = len(self.log) - 1
            my_last_term = self.log[my_last_index]["term"]
            
            log_ok = (last_log_term > my_last_term) or (last_log_term == my_last_term and last_log_index >= my_last_index)
            
            if term == self.current_term and (self.voted_for is None or self.voted_for == candidate_id) and log_ok:
                vote_granted = True
                self.voted_for = candidate_id
                self.reset_election_timeout()
                
            return {"term": self.current_term, "vote_granted": vote_granted}

        if msg_type == "AppendEntries":
            term = data["term"]
            leader_id = data["leader_id"]
            prev_log_index = data["prev_log_index"]
            prev_log_term = data["prev_log_term"]
            entries = data["entries"]
            leader_commit = data["leader_commit"]
            
            if term > self.current_term:
                self.transition_to_follower(term, leader_id)
            elif term == self.current_term:
                self.leader_id = leader_id
                self.reset_election_timeout()
                
            if term < self.current_term:
                return {"term": self.current_term, "success": False}
                
            if prev_log_index >= len(self.log) or self.log[prev_log_index]["term"] != prev_log_term:
                return {"term": self.current_term, "success": False}
                
            self.log = self.log[:prev_log_index + 1] + entries
            
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)
                self.apply_logs()
                
            return {"term": self.current_term, "success": True}

    def run_server(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(('127.0.0.1', self.port))
        sock.listen(5)
        while True:
            try:
                conn, _ = sock.accept()
                raw_data = conn.recv(65536).decode('utf-8')
                if raw_data:
                    req = json.loads(raw_data)
                    res = self.handle_rpc(req)
                    conn.sendall(json.dumps(res).encode('utf-8'))
                conn.close()
            except Exception:
                pass

    def send_rpc(self, port, msg):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(0.5)
            s.connect(('127.0.0.1', port))
            s.sendall(json.dumps(msg).encode('utf-8'))
            res = json.loads(s.recv(65536).decode('utf-8'))
            s.close()
            return res
        except Exception:
            return None

if __name__ == '__main__':
    cluster_config = {"1": 8001, "2": 8002, "3": 8003}
    if len(sys.argv) < 2:
        print("Usage: python raft_node.py [node_id]")
        sys.exit(1)
    my_id = sys.argv[1]
    print(f"--- Launching Raft Node {my_id} on port {cluster_config[my_id]} ---")
    node = RaftNode(my_id, cluster_config)
    while True:
        time.sleep(1)