# Enable v6: synthetic cloud acceptance test

Operator only. Do not use Amy's connection, installation, project, key, bucket,
real export or submission budget. This procedure does not authorize private
scoring. Do not add the test enrollment to a benchmark family.

1. Stage the public release in a **new** directory. The script pins every byte
   in the package, including the fictional cells and images, and changes only
   the task ID. It refuses any other source package.

   ```sh
   fixture_root=$(mktemp -d)
   python deploy/confidential/enable-fixture/stage.py /path/to/public-v6/he_cell_protein_v1 "$fixture_root/task"
   ```

2. Enroll **only** that staged task as `he_cell_protein_v6_synthetic_canary`.
   Publish its own streaming image settings with the existing signed v6 image,
   source and verified build provenance. Use `--for-task he_cell_protein_v6_synthetic_canary
   --stream-bundles --pilot-project biomodelbench` and workload identity
   `bmb-enable-canary@biomodelbench.iam.gserviceaccount.com`. Do not edit global
   settings. Normal shared-project pilot launches are still refused.

3. BMB admin: provision that dedicated workload service account for Confidential
   Space and pulling the pinned image; allow the hub launcher to act as **that
   account**. Do not grant the service account direct access to provider data.
   A BMB administrator with the necessary KMS, Storage and workload-identity
   setup permissions can perform the one-time uploader step themselves instead of
   granting the operator project-wide roles. The uploader creates a **fresh**
   enrollment-specific key, bucket and attestation rule in `biomodelbench`;
   neither an old scratch key nor access to Enable's project is required.

4. With a fresh installation and the **new synthetic code**, review and upload
   **only the exact staged fixture**:

   ```sh
   curl -fsSL https://eval.biomodelbench.org/confidential.sh | \
     BMB_DIR="$fixture_root/install" sh -s -- "$SYNTHETIC_CODE" \
       --project biomodelbench --region us-central1 --require-streaming \
       --expect-image-digest sha256:513fdd47a2b023333180bc7cfeb69fc31cb8af3d5c43edfecdb3ce06ff8aef91 \
       --data "$fixture_root/task/synthetic-cells"
   ```

5. With a synthetic-only submission budget, submit the included `smoke/` bundle
   to the synthetic task. From the BMB hub, request the VM with
   `bmb-hub --state "$HUB_STATE" enable-synthetic-canary`. The command refuses
   if other work is queued or assigned at preflight. This is not a quota
   reservation: coordinate the test window with ops. It requests one
   Flex-start VM in one zone, capped at one hour once running. No forced
   replacement or automatic retry. A returned operation ID means **requested**,
   not success. If setup fails, inspect the operation before retrying.

6. Verify hardware unsealing, worker self-test and a *completed* validation job
   with only `cell_rank_r` and `cell_mae`. Request a synthetic final and check
   the gated final output. Validation and test have 16 and 20 fictional cells.
   Confirm the VM has terminated and its boot disk has been released.

Keep Enable upload-only throughout. After a passing cloud test, private scoring
still needs an approved compute project/identity and fresh provider consent.
The ordinary pilot launcher rejects the hub project; this synthetic command
must never be used as the production solution. Keep dispatch blocked until
scoring consent (not the previous upload-only approval) has been recorded.
