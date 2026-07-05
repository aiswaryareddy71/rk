import socket
import json
import time

def send_cmd(port, payload):
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(2.0)
        s.connect(('127.0.0.1', port))
        s.sendall(json.dumps(payload).encode('utf-8'))
        response = json.loads(s.recv(4096).decode('utf-8'))
        s.close()
        return response
    except Exception as e:
        return {"status": "CONNECTION_FAILED", "error": str(e)}

def client_request(target_port, op_command):
    msg = {
        "type": "CLIENT_PUT" if op_command.startswith("PUT") else "CLIENT_GET",
        "command": op_command
    }
    print(f"\n🚀 Sending '{op_command}' to target node port {target_port}...")
    res = send_cmd(target_port, msg)
    
    if res.get("status") == "REDIRECT":
        leader_port = res.get("leader_port")
        if leader_port:
            print(f"↪️ Node redirected us! Routing operation to active Cluster Leader on port: {leader_port}")
            res = send_cmd(leader_port, msg)
        else:
            print("⚠️ Cluster is currently electing a leader. Try again in a moment.")
            return

    print(f"📥 Response received: {res}")

if __name__ == "__main__":
    client_request(8002, "PUT engineering_level senior")
    time.sleep(0.5)
    client_request(8003, "GET engineering_level")