import socket
import sys
import time

def test_connection(host, port):
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(3)
        result = sock.connect_ex((host, port))
        sock.close()
        return result == 0
    except:
        return False

print("Testing Kafka connections...")
hosts = ['kafka', 'localhost', 'host.docker.internal']

for host in hosts:
    if test_connection(host, 9092):
        print(f"✅ {host}:9092 is reachable")
        sys.exit(0)
    else:
        print(f"❌ {host}:9092 not reachable")

print("All connection attempts failed")
sys.exit(1)