#!/bin/bash
set -e

# Since this script must be run as root:
if [ "$EUID" -ne 0 ]; then
  echo "Please run as root (using sudo)"
  exit 1
fi

echo "=== 1. Installing WireGuard and Qrencode ==="
apt-get update
apt-get install -y wireguard qrencode iptables

echo "=== 2. Enabling IPv4 Forwarding ==="
echo "net.ipv4.ip_forward=1" > /etc/sysctl.d/99-wireguard-forward.conf
sysctl --system

echo "=== 3. Generating Keys ==="
mkdir -p /etc/wireguard
cd /etc/wireguard
umask 077

# Generate server keys
if [ ! -f server.key ]; then
  wg genkey > server.key
  cat server.key | wg pubkey > server.pub
fi

# Generate client keys
if [ ! -f client.key ]; then
  wg genkey > client.key
  cat client.key | wg pubkey > client.pub
fi

SERVER_PRIV_KEY=$(cat server.key)
SERVER_PUB_KEY=$(cat server.pub)
CLIENT_PRIV_KEY=$(cat client.key)
CLIENT_PUB_KEY=$(cat client.pub)

# Find network interface
EXT_INTERFACE=$(ip route show | grep default | awk '{print $5}' | head -n1)
if [ -z "$EXT_INTERFACE" ]; then
  EXT_INTERFACE="enp39s0"
fi
echo "Using network interface: $EXT_INTERFACE"

echo "=== 4. Creating Server Config (wg0.conf) ==="
cat <<CONF > /etc/wireguard/wg0.conf
[Interface]
PrivateKey = $SERVER_PRIV_KEY
Address = 10.8.0.1/24
ListenPort = 51820

PostUp = iptables -A FORWARD -i %i -j ACCEPT; iptables -A FORWARD -o %i -m state --state RELATED,ESTABLISHED -j ACCEPT; iptables -t nat -A POSTROUTING -o $EXT_INTERFACE -j MASQUERADE
PostDown = iptables -D FORWARD -i %i -j ACCEPT; iptables -D FORWARD -o %i -m state --state RELATED,ESTABLISHED -j ACCEPT; iptables -t nat -D POSTROUTING -o $EXT_INTERFACE -j MASQUERADE

[Peer]
PublicKey = $CLIENT_PUB_KEY
AllowedIPs = 10.8.0.2/32
CONF

echo "=== 5. Creating Client Config (wg0-client.conf) ==="
PUBLIC_IP=$(curl -s ifconfig.me)
if [ -z "$PUBLIC_IP" ]; then
  PUBLIC_IP="18.181.232.102"
fi
echo "Using Public IP: $PUBLIC_IP"

cat <<CONF > /home/ubuntu/wg0-client.conf
[Interface]
PrivateKey = $CLIENT_PRIV_KEY
Address = 10.8.0.2/24
DNS = 1.1.1.1, 8.8.8.8

[Peer]
PublicKey = $SERVER_PUB_KEY
Endpoint = $PUBLIC_IP:51820
AllowedIPs = 0.0.0.0/0
PersistentKeepalive = 25
CONF

chmod 600 /home/ubuntu/wg0-client.conf
chown ubuntu:ubuntu /home/ubuntu/wg0-client.conf

echo "=== 6. Enabling and Starting WireGuard service ==="
systemctl enable wg-quick@wg0
systemctl restart wg-quick@wg0

echo "=== Setup completed successfully! ==="
