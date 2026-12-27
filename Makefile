.PHONY: test desktop-build desktop-test desktop-frontend desktop-run desktop-frontend-dev

test:
	go test ./...

desktop-frontend:
	cd desktop/frontend && npm ci --no-audit --no-fund && npm run build

desktop-build:
	cd desktop && ./build.sh

desktop-test: desktop-frontend
	cd desktop && go test ./...
	cd desktop/frontend && npm test

desktop-run:
	cd desktop && ./build.sh run

desktop-frontend-dev:
	cd desktop/frontend && npm run dev
