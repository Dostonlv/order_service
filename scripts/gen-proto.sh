#!/bin/bash
set -e
CURRENT_DIR=$1
PROTO_MODULE=${2:-swiftorder_protos}
MODULE=${3:-gitlab.com/swiftorder/order_service}
OUT_DIR=swiftorder

rm -rf "${CURRENT_DIR}/${OUT_DIR}"
rm -rf "${CURRENT_DIR}/gitlab.com"
mkdir -p "${CURRENT_DIR}/${OUT_DIR}"

if [ ! -d "${CURRENT_DIR}/${PROTO_MODULE}" ]; then
  echo "Proto module dir not found: ${CURRENT_DIR}/${PROTO_MODULE}"
  exit 1
fi

# module= — chiqishni CURRENT_DIR/swiftorder/ ga tushirish (gitlab.com/... yo'q)
GO_OPT_ARGS=(--go_opt=module="${MODULE}")
GRPC_OPT_ARGS=(--go-grpc_opt=require_unimplemented_servers=false --go-grpc_opt=module="${MODULE}")

for f in "${CURRENT_DIR}/${PROTO_MODULE}"/*.proto; do
  [ -f "$f" ] || continue
  base=$(basename "$f")
  pkg=$(grep -E '^option go_package' "$f" | sed 's|.*proto/||;s|";.*||')
  [ -n "$pkg" ] || continue
  GO_OPT_ARGS+=(--go_opt="M${base}=${MODULE}/${OUT_DIR}/${pkg}")
  GRPC_OPT_ARGS+=(--go-grpc_opt="M${base}=${MODULE}/${OUT_DIR}/${pkg}")
done

protoc -I="${CURRENT_DIR}/${PROTO_MODULE}" -I /usr/local/include \
  --go_out="${CURRENT_DIR}" "${GO_OPT_ARGS[@]}" \
  --go-grpc_out="${CURRENT_DIR}" "${GRPC_OPT_ARGS[@]}" \
  "${CURRENT_DIR}/${PROTO_MODULE}"/*.proto
