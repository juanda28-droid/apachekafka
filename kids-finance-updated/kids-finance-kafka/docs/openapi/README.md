## Exportar especificaciones OpenAPI

Cada microservicio expone su especificación OpenAPI a través del endpoint `/openapi.json` de FastAPI.  Para generar y guardar los archivos OpenAPI en esta carpeta, siga estos pasos una vez que los servicios estén en ejecución (por ejemplo mediante `docker-compose up`):

```bash
# Desde la raíz del proyecto
mkdir -p docs/openapi

# API Gateway
curl -s http://localhost:8000/openapi.json > docs/openapi/api-gateway.json

# MS Puntos
curl -s http://localhost:8001/openapi.json > docs/openapi/ms-puntos.json

# MS Emociones
curl -s http://localhost:8002/openapi.json > docs/openapi/ms-emociones.json
```

Se recomienda utilizar una herramienta como [Spectral](https://github.com/stoplightio/spectral) para evaluar estas especificaciones y corregir malas prácticas de diseño.  Ejemplo:

```bash
npx @stoplight/spectral-cli lint docs/openapi/api-gateway.json
```