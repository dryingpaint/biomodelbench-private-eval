#!/usr/bin/env bash
# The network sealed nodes start on: no public addresses, no inbound connections, and
# outbound HTTPS only to the hub and to Google's APIs (the provider's bucket and key,
# attestation, the image, the GPU driver, model files). Safe to run again.
#   HUB_IP=<the hub's public address> deploy/confidential/network.sh
# Then: bmb-hub confidential-network bmb-sealed
# It is its own VPC, so nothing here applies to the hub or any other VM. Google's APIs are
# reached through private.googleapis.com (Private Google Access plus private DNS zones), the
# hub through Cloud NAT; the firewall allows those two destinations and logs what it denies:
#   gcloud logging read 'jsonPayload.rule_details.reference:"bmb-sealed-egress-deny"'
set -euo pipefail
PROJECT="${PROJECT:-biomodelbench}"; NET="${NET:-bmb-sealed}"
: "${HUB_IP:?HUB_IP=<public address of the hub>}"
REGIONS="${REGIONS:-us-central1 us-east5 europe-west4}"     # sealed_launcher.PLACES
VIP=199.36.153.8/30                                          # private.googleapis.com
g() { gcloud --project "$PROJECT" --quiet "$@"; }
exists() { "$@" >/dev/null 2>&1; }

g services enable dns.googleapis.com
exists g compute networks describe "$NET" || g compute networks create "$NET" --subnet-mode custom
i=0
for R in $REGIONS; do
  exists g compute networks subnets describe "$NET" --region "$R" ||
    g compute networks subnets create "$NET" --network "$NET" --region "$R" \
      --range "10.200.$i.0/24" --enable-private-ip-google-access
  exists g compute routers describe "$NET-$R" --region "$R" ||
    g compute routers create "$NET-$R" --network "$NET" --region "$R"
  exists g compute routers nats describe "$NET" --router "$NET-$R" --region "$R" ||
    g compute routers nats create "$NET" --router "$NET-$R" --region "$R" \
      --auto-allocate-nat-external-ips --nat-all-subnet-ip-ranges
  i=$((i + 1))
done
# No ingress rule: a VPC denies all inbound connections unless a rule allows them.
if exists g compute firewall-rules describe "$NET-egress-allow"; then
  g compute firewall-rules update "$NET-egress-allow" --destination-ranges "$HUB_IP/32,$VIP"
else
  g compute firewall-rules create "$NET-egress-allow" --network "$NET" --direction EGRESS \
    --priority 1000 --action ALLOW --rules tcp:443 --destination-ranges "$HUB_IP/32,$VIP" \
    --description "Sealed nodes: HTTPS to the hub and to Google APIs (private.googleapis.com) only"
fi
# Attestation fetches Google's certificate chain over plain HTTP (a storage.googleapis.com
# address): without this the node never gets its token (found by a self-test launch).
exists g compute firewall-rules describe "$NET-egress-allow-google-http" ||
  g compute firewall-rules create "$NET-egress-allow-google-http" --network "$NET" --direction EGRESS \
    --priority 1000 --action ALLOW --rules tcp:80 --destination-ranges "$VIP" \
    --description "Sealed nodes: attestation fetches Google's certificate chain over HTTP (private.googleapis.com only)"
exists g compute firewall-rules describe "$NET-egress-deny" ||
  g compute firewall-rules create "$NET-egress-deny" --network "$NET" --direction EGRESS \
    --priority 65000 --action DENY --rules all --destination-ranges 0.0.0.0/0 --enable-logging \
    --description "Sealed nodes: no other outbound traffic (logged)"
for Z in googleapis.com pkg.dev gcr.io; do
  ZN="$NET-${Z//./-}"
  exists g dns managed-zones describe "$ZN" && continue
  g dns managed-zones create "$ZN" --dns-name "$Z." --visibility private --networks "$NET" \
    --description "Sealed nodes reach Google APIs through private.googleapis.com"
  g dns record-sets create "$Z." --zone "$ZN" --type A --ttl 300 \
    --rrdatas 199.36.153.8,199.36.153.9,199.36.153.10,199.36.153.11
  g dns record-sets create "*.$Z." --zone "$ZN" --type CNAME --ttl 300 --rrdatas "$Z."
done
echo "Network $NET is ready. Use it: bmb-hub confidential-network $NET"
