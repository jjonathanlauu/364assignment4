This project implements a simple peer-to-peer (P2P) file sharing system.  
Each peer can advertise the files in its shared directory, discover files offered  
by other peers, request files, and transfer files over TCP sockets. A tracker  
server is included to help peers automatically discover each other.

Each peer runs as both a TCP server and client.  
Peers advertise their available files to other peers, store offers they receive,  
and use that information to determine which peer hosts a requested file.  
File transfers occur in fixed-size chunks (1024 bytes) with acknowledgments  
for reliability. The tracker maintains a list of active peers and returns it  
whenever a peer registers.

Run: 
Terminal 1:
python tracker_server.py

Terminal 2:
python peer.py --peer-id 1 --port 5051 --shared-dir peer1_shared \
  --tracker-host 127.0.0.1 --tracker-port 6000

Terminal 3:
python peer.py --peer-id 2 --port 5052 --shared-dir peer2_shared \
  --tracker-host 127.0.0.1 --tracker-port 6000
