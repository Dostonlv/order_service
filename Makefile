CURRENT_DIR=$(shell pwd)
APP=$(shell basename ${CURRENT_DIR})
APP_CMD_DIR=${CURRENT_DIR}/cmd

REGISTRY=registry.gitlab.com
TAG=latest
ENV_TAG=latest
PROJECT_NAME=swiftorder

PROTO_MODULE=swiftorder_protos
GO_MODULE=$(shell go list -m 2>/dev/null || echo "gitlab.com/swiftorder/order_service")

build-image:
	docker build --rm -t ${REGISTRY}/${PROJECT_NAME}/${APP}:${TAG} .
	docker tag ${REGISTRY}/${PROJECT_NAME}/${APP}:${TAG} ${REGISTRY}/${PROJECT_NAME}/${APP}:${ENV_TAG}

scan-image:
	trivy image -f json -o image-scan-report.json ${REGISTRY}/${PROJECT_NAME}/${APP}:${TAG}
	trivy image --exit-code 1 --ignore-unfixed --severity CRITICAL ${REGISTRY}/${PROJECT_NAME}/${APP}:${TAG}

push-image:
	docker push ${REGISTRY}/${PROJECT_NAME}/${APP}:${TAG}
	docker push ${REGISTRY}/${PROJECT_NAME}/${APP}:${ENV_TAG}

clear-image:
	docker rmi ${REGISTRY}/${PROJECT_NAME}/${APP}:${TAG}
	docker rmi ${REGISTRY}/${PROJECT_NAME}/${APP}:${ENV_TAG}

pull-proto-module:
	git submodule update --init --recursive

update-proto-module:
	git submodule update --remote --merge

proto:
	./scripts/gen-proto.sh ${CURRENT_DIR} ${PROTO_MODULE} ${GO_MODULE}

copy-proto-module:
	rm -rf ${CURRENT_DIR}/protos
	mkdir -p ${CURRENT_DIR}/protos
	cp ${CURRENT_DIR}/${PROTO_MODULE}/*_service* ${CURRENT_DIR}/protos/

migrate-up:
	migrate -path ./migrations -database "$${DATABASE_URL}" up

migrate-down:
	migrate -path ./migrations -database "$${DATABASE_URL}" down 1

build-with-migrate:
	go build -tags migrate -o ${APP}-with-migrate ./cmd/

run:
	go run -tags migrate ./cmd/

postgres-up:
	docker compose up -d postgres

jaeger-up:
	docker compose up -d jaeger

up:
	docker compose up -d postgres jaeger

postgres-down:
	docker compose down

dev-env:
	@echo "export POSTGRES_HOST=localhost"
	@echo "export POSTGRES_PORT=5434"
	@echo "export POSTGRES_USER=order_service"
	@echo "export POSTGRES_PASSWORD=JDSrOhOwuaMUeG03DDcXAfYkczrwHoNP"
	@echo "export POSTGRES_DATABASE=order_service"

gen-password:
	@openssl rand -base64 24

.PHONY: build-image scan-image push-image clear-image pull-proto-module update-proto-module proto copy-proto-module migrate-up migrate-down build-with-migrate run postgres-up postgres-down dev-env gen-password jaeger-up up
