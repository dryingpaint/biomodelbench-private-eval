#!/bin/sh
# BioModelBench, sealed mode: the one command providers run.
#   curl -fsSL https://<hub>/confidential.sh | sh -s -- <CODE> --data <file> --project <gcp project>
# Runs on Linux or macOS, wherever your data and the Google Cloud CLI are.
# Checks and splits your data here, shows what you're approving, then encrypts
# it with your own key and uploads it to your own bucket. Nothing to keep running.
set -eu
HUB="${BMB_HUB:-__BMB_HUB__}"
DIR="${BMB_DIR:-$HOME/bmb-confidential}"
extras=seal
stream_refresh=
atlas=
for arg do
  case "$arg" in
    --require-streaming) extras=seal,stream; stream_refresh=--reinstall-package=bmb-eval ;;
    --atlas-mapping|--atlas-mapping=*)
      if [ -n "$atlas" ]; then echo "Use one Atlas mapping."; exit 1; fi
      atlas=yes
      # The local app path and package version can be unchanged on re-approval.
      # Refresh the reviewed adapter list without replacing provider state.
      stream_refresh=--reinstall-package=bmb-eval
      # One resumable object, with no temporary composite components or macOS SDK worker pool.
      export CLOUDSDK_STORAGE_PROCESS_COUNT=1 CLOUDSDK_STORAGE_THREAD_COUNT=1
      export CLOUDSDK_STORAGE_PARALLEL_COMPOSITE_UPLOAD_ENABLED=False
      extras=seal,stream ;;
    --?*)
      # argparse in an older installed client accepts shortened options.
      # Never mistake an abbreviated isolated install for an ordinary one.
      flag=${arg%%=*}
      case "--atlas-mapping" in "$flag"?*) echo "Write --atlas-mapping in full."; exit 1 ;; esac
      case "--require-streaming" in "$flag"?*) echo "Write --require-streaming in full."; exit 1 ;; esac ;;
  esac
done
if [ -n "$atlas" ]; then
  for arg do
    case "$arg" in
      --dir|--dir=*|--hub|--hub=*|--yes)
        echo "Use the original Atlas installer and its original settings."; exit 1 ;;
    esac
  done
  NS=$(python3 -IBS -c 'import hashlib,re,sys
if not re.fullmatch(r"[A-Z0-9]{4}-[A-Z0-9]{4}-[A-Z0-9]{4}",sys.argv[1]):
    sys.exit("Use the original uppercase Atlas code first, without a URL or extra spaces.")
print(hashlib.sha256(("bmb-stream:"+sys.argv[1]).encode()).hexdigest()[:16])' "$1")
  DIR="$DIR/isolated/$NS"
fi
say() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }

if ! command -v gcloud >/dev/null; then
  echo "This needs the Google Cloud CLI: https://cloud.google.com/sdk/docs/install" >&2
  exit 1
fi
# Everything downloads from the hub or PyPI: networks that allow those often block GitHub,
# where uv and the Python it installs come from (the hub passes those files through).
UV_VERSION=0.13.1
case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) UV_TARGET=aarch64-apple-darwin ;;
  Darwin-x86_64) UV_TARGET=x86_64-apple-darwin ;;
  Linux-x86_64) UV_TARGET=x86_64-unknown-linux-musl ;;
  Linux-aarch64|Linux-arm64) UV_TARGET=aarch64-unknown-linux-musl ;;
  *) echo "This runs on macOS or Linux (x86_64 or ARM); this computer is $(uname -s) $(uname -m)." >&2; exit 1 ;;
esac
cat <<'EOF'
Connecting your data to BioModelBench (sealed). What happens, and how long each part usually takes:
  1. Install the BioModelBench tool and Python               1-2 minutes
  2. Check your data and prepare it on this computer          seconds to a few minutes, by data size
  3. Show you exactly what's shared, and ask you to approve
  4. Set up your key and storage in Google Cloud              1-2 minutes the first time
  5. Encrypt your data on this computer and upload it         about a minute per 500 MB
Nothing is uploaded until you approve in step 3.
EOF
say "Installing the BioModelBench tool to $DIR (usually 1-2 minutes)"
mkdir -p "$DIR/app" "$DIR/bin"
chmod 700 "$DIR"
if [ -n "$stream_refresh" ]; then
  # Pin the Hub download before installing. A release rollover is not a retry.
  expected=__BMB_CLIENT_SHA256__
  package=$(mktemp "$DIR/.client.XXXXXXXX")
  trap 'rm -f "$package"' EXIT
  curl -fsSL "$HUB/bmb-eval.tar.gz" > "$package"
  if command -v sha256sum >/dev/null; then
    actual=$(sha256sum < "$package")
  elif command -v shasum >/dev/null; then
    actual=$(shasum -a 256 < "$package")
  else
    actual=$(python3 -IBS -c 'import hashlib,sys
h=hashlib.sha256()
for chunk in iter(lambda:sys.stdin.buffer.read(1048576),b""): h.update(chunk)
print(h.hexdigest())' < "$package")
  fi
  if [ "${actual%% *}" != "$expected" ]; then
    echo "The download does not match the installer. Stop and contact the operator."; exit 1
  fi
  tar -xzf "$package" -C "$DIR/app"
elif ! curl -fsSL "$HUB/bmb-eval.tar.gz" | tar -xz -C "$DIR/app"; then
  echo "Couldn't download from $HUB. This computer needs to reach it over HTTPS." >&2
  exit 1
fi
if [ "$("$DIR/bin/uv" --version 2>/dev/null | cut -d' ' -f2)" != "$UV_VERSION" ]; then
  if ! curl -fsSL "$HUB/dl/uv/$UV_VERSION/uv-$UV_TARGET.tar.gz" | tar -xz -C "$DIR/bin" --strip-components 1; then
    echo "Couldn't download uv (the Python installer) from $HUB." >&2
    exit 1
  fi
fi
# UV_NATIVE_TLS: trust this computer's certificates (as curl does), so networks that
# inspect HTTPS with their own certificate authority work.
export UV_PYTHON_INSTALL_MIRROR="$HUB/dl/python" UV_PYTHON_INSTALL_DIR="$DIR/python" \
       UV_CACHE_DIR="$DIR/cache" UV_NATIVE_TLS=1
# A PyPI mirror your network uses (pip's setting) works too.
if [ -z "${UV_DEFAULT_INDEX:-}" ]; then
  INDEX="${PIP_INDEX_URL:-$(cat "$HOME/.config/pip/pip.conf" "$HOME/.pip/pip.conf" \
    "$HOME/Library/Application Support/pip/pip.conf" /etc/pip.conf /etc/xdg/pip/pip.conf 2>/dev/null |
    sed -n 's/^[[:space:]]*index-url[[:space:]]*=[[:space:]]*//p' | head -n 1)}"
  if [ -n "$INDEX" ]; then export UV_DEFAULT_INDEX="$INDEX"; fi
fi
if [ ! -x "$DIR/.venv/bin/python" ] && ! "$DIR/bin/uv" venv -q --python 3.12 "$DIR/.venv"; then
  echo "Couldn't install Python 3.12 (downloaded through $HUB)." >&2
  exit 1
fi
if ! VIRTUAL_ENV="$DIR/.venv" "$DIR/bin/uv" pip install -q ${stream_refresh:+"$stream_refresh"} "$DIR/app[$extras]"; then
  echo "Couldn't download Python packages from ${UV_DEFAULT_INDEX:-PyPI (pypi.org, files.pythonhosted.org)}." >&2
  echo "If your network uses a PyPI mirror, run: export PIP_INDEX_URL=<its URL>, then the same command again." >&2
  exit 1
fi
if [ -n "$stream_refresh" ]; then
  BMB_CALLER_CWD="$(pwd)" "$DIR/.venv/bin/python" -IB -X "pycache_prefix=$package.pyc" \
    "$DIR/app/deploy/confidential/verify-client.py" "$package" "$expected" \
    connect-confidential --hub "$HUB" --dir "$DIR" "$@"
else
  BMB_CALLER_CWD="$(pwd)" "$DIR/.venv/bin/bmb-eval" connect-confidential --hub "$HUB" --dir "$DIR" "$@"
fi
