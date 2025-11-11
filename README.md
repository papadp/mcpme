
# Tunnel cmd
ssh -f -N -T -R 0.0.0.0:5000:127.0.0.1:3000 ubuntu@vps-e54496f4.vps.ovh.net


# Server config
Server requirements (on the remote host’s sshd)

In /etc/ssh/sshd_config:

AllowTcpForwarding yes
GatewayPorts clientspecified   # or: GatewayPorts yes


Then reload:

sudo systemctl reload sshd

# Deploy