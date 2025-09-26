## Makefile para automatizar tareas comunes

up:
	docker compose up -d

down:
	docker compose down

logs:
	docker compose logs -f

lint:
	# Ejecutar pylint sobre los servicios (requiere instalar pylint en el entorno)
	# Este comando devolverá 0 aunque haya warnings; revise la salida para mejorar el código
	python3 -m pylint services/api_gateway/main.py services/ms_puntos/main.py services/ms_emociones/main.py || true

spectral:
	# Ejecutar Spectral sobre las especificaciones OpenAPI (previamente exportadas)
	npx @stoplight/spectral-cli lint docs/openapi/*.json

openapi:
	# Exportar OpenAPI desde los servicios en ejecución
	mkdir -p docs/openapi
	curl -s http://localhost:8000/openapi.json > docs/openapi/api-gateway.json
	curl -s http://localhost:8001/openapi.json > docs/openapi/ms-puntos.json
	curl -s http://localhost:8002/openapi.json > docs/openapi/ms-emociones.json

.PHONY: up down logs lint spectral openapi