#!/bin/bash
#
# Get a free, publicly trusted Let's Encrypt certificate for the
# Billionaire Strategy robot dashboard (port 8765), put it where the
# robot looks for it, and keep it renewed automatically.
#
# Browsers trust Let's Encrypt everywhere, so there is no warning page
# and nothing to install on your phone or computer.
#
# Usage (on the machine that runs the robot):
#
#   sudo bash setup_https_letsencrypt.sh <public-ip-or-domain>
#
#   sudo bash setup_https_letsencrypt.sh 203.0.113.10
#   sudo bash setup_https_letsencrypt.sh robot.example.com
#
# Requirements:
#   * The address must point at THIS machine from the internet.
#   * Port 80 must be reachable from the internet (router/cloud firewall
#     forward) while the certificate is issued or renewed.  The
#     dashboard itself keeps running on 8765.
#   * A bare IP address gets a "shortlived" certificate (160 hours,
#     Let's Encrypt policy) and needs certbot 5.4+, installed below.
#     Renewal is automatic and the robot reloads it without a restart.
#
# Then open the dashboard at https://<that-address>:8765/ - the website
# login is still required exactly as before.
#
set -euo pipefail

ADDRESS="${1:-}"
CONTACT_EMAIL="droark28.wisdom.before.action@gmail.com"
STAGING="${STAGING:-0}"          # STAGING=1 for an untrusted test run
DASHBOARD_PORT="${DASHBOARD_PORT:-8765}"

if [ -z "$ADDRESS" ]; then
    echo "Usage: sudo bash $0 <public-ip-or-domain>" >&2
    exit 1
fi
if [ "$(id -u)" -ne 0 ]; then
    echo "Run this with sudo:  sudo bash $0 $ADDRESS" >&2
    exit 1
fi

RUN_AS_USER="${SUDO_USER:-$(id -un)}"
HOME_DIR="$(getent passwd "$RUN_AS_USER" | cut -d: -f6)"
# These match the paths the robot checks automatically.
DEST_CERT="$HOME_DIR/.billionaire_robot_cert.pem"
DEST_KEY="$HOME_DIR/.billionaire_robot_key.pem"
DEPLOY_HOOK="/etc/letsencrypt/renewal-hooks/deploy/billionaire_robot_copy.sh"

say() { echo; echo "=== $* ==="; }

is_ip=0
if [[ "$ADDRESS" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || [[ "$ADDRESS" == *:* ]]; then
    is_ip=1
fi

############################################################
say "Checking certbot"
############################################################
need_snap=0
min_version="2.0.0"
[ "$is_ip" -eq 1 ] && min_version="5.4.0"
if ! command -v certbot >/dev/null 2>&1; then
    need_snap=1
else
    have="$(certbot --version 2>&1 | awk '{print $2}')"
    echo "certbot $have is installed."
    if [ "$(printf '%s\n%s\n' "$have" "$min_version" | sort -V | head -n1)" != "$min_version" ]; then
        echo "Need certbot $min_version or newer for this address."
        need_snap=1
    fi
fi
if [ "$need_snap" -eq 1 ]; then
    say "Installing certbot from snap"
    if ! command -v snap >/dev/null 2>&1; then
        apt-get update && apt-get install -y snapd
    fi
    snap install core; snap refresh core
    apt-get remove -y certbot 2>/dev/null || true
    systemctl daemon-reload 2>/dev/null || true
    snap install --classic certbot
    ln -sf /snap/bin/certbot /usr/bin/certbot
fi

############################################################
say "Checking port 80"
############################################################
if ss -lntp 2>/dev/null | grep -qE ':80[[:space:]]'; then
    echo "Something is already listening on port 80:"
    ss -lntp | grep -E ':80[[:space:]]'
    echo "The challenge needs port 80 to itself. Stop it, run this, start it again."
    exit 1
fi
if command -v ufw >/dev/null 2>&1 && ufw status 2>/dev/null | grep -q "Status: active"; then
    ufw allow 80/tcp || true
    ufw allow "$DASHBOARD_PORT/tcp" || true
fi
echo "Port 80 is free here. It must also be forwarded from the internet to this machine."

############################################################
say "Installing the deploy hook"
############################################################
mkdir -p "$(dirname "$DEPLOY_HOOK")"
cat > "$DEPLOY_HOOK" <<HOOK
#!/bin/bash
# Written by setup_https_letsencrypt.sh (Billionaire Strategy robot).
# Copies the renewed certificate where the robot reads it; the robot
# reloads it within an hour without a restart.
set -eu
case "\${RENEWED_LINEAGE:-}" in
    */"$ADDRESS"|"") ;;
    *) exit 0 ;;
esac
SRC="/etc/letsencrypt/live/$ADDRESS"
install -o "$RUN_AS_USER" -g "$RUN_AS_USER" -m 644 "\$SRC/fullchain.pem" "$DEST_CERT"
install -o "$RUN_AS_USER" -g "$RUN_AS_USER" -m 600 "\$SRC/privkey.pem"   "$DEST_KEY"
logger -t billionaire_robot "new dashboard TLS certificate copied"
HOOK
chmod 755 "$DEPLOY_HOOK"

############################################################
say "Requesting the certificate"
############################################################
extra=()
[ "$STAGING" -eq 1 ] && extra+=(--staging)
if [ "$is_ip" -eq 1 ]; then
    extra+=(--preferred-profile shortlived --ip-address "$ADDRESS")
else
    extra+=(-d "$ADDRESS")
fi
certbot certonly --standalone --non-interactive --agree-tos \
    --email "$CONTACT_EMAIL" --cert-name "$ADDRESS" \
    --key-type ecdsa --reuse-key --deploy-hook "$DEPLOY_HOOK" \
    "${extra[@]}"

say "Copying the certificate now"
RENEWED_LINEAGE="/etc/letsencrypt/live/$ADDRESS" bash "$DEPLOY_HOOK"
ls -l "$DEST_CERT" "$DEST_KEY"

############################################################
say "Automatic renewal"
############################################################
systemctl enable --now snap.certbot.renew.timer 2>/dev/null \
    || systemctl enable --now certbot.timer 2>/dev/null || true
systemctl list-timers 2>/dev/null | grep -i certbot || \
    echo "No certbot timer found; add a cron entry:  0 */6 * * * certbot renew -q"
certbot renew --dry-run --cert-name "$ADDRESS" || \
    echo "WARNING: renewal dry run failed - check that port 80 is reachable from the internet."

say "Done"
echo "Restart the robot once (or wait up to an hour) and open:"
echo "   https://$ADDRESS:$DASHBOARD_PORT/"
echo "The website login is still required."
