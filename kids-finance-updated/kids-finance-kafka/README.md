# Kids Finance – Arquitectura de microservicios

Este repositorio contiene una solución completa para el avance del proyecto de microservicios solicitado.  Se parte de un escenario en el que niñas y niños ganan puntos por completar tareas, pueden canjearlos por recompensas y registran cómo se sintieron al hacerlo.  La arquitectura implementa el patrón **Kafka first** con microservicios desacoplados, almacenamiento en PostgreSQL y MongoDB, y una API REST documentada con Swagger.

## Estructura del proyecto

```
kids-finance-kafka/
├── app/                   # Scripts de ejemplo originales (no utilizados en la entrega)
├── services/
│   ├── api_gateway/       # API REST que publica eventos y expone consultas
│   │   ├── main.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   ├── ms_puntos/         # Microservicio de puntos
│   │   ├── main.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   └── ms_emociones/      # Microservicio de emociones
│       ├── main.py
│       ├── requirements.txt
│       └── Dockerfile
├── docker-compose.yml     # Orquestación de contenedores
├── docs/
│   ├── requerimientos.md  # Historias de usuario y ODS
│   ├── openapi/           # Instrucciones para exportar OpenAPI
│   └── ddd/               # Diagramas en PlantUML
├── .spectral.yaml         # Configuración para spectral
├── sonar-project.properties
├── .env.example           # Variables de entorno de ejemplo
└── Makefile               # Atajos para tareas comunes
```

## Primeros pasos

1. **Clonar el repositorio** en su estación de trabajo.

2. **Crear las tablas necesarias** en PostgreSQL.  Puede conectarse al contenedor `postgres` y ejecutar:

   ```sql
   CREATE TABLE IF NOT EXISTS saldos (
       cuenta_id UUID PRIMARY KEY,
       saldo BIGINT NOT NULL DEFAULT 0,
       created_at TIMESTAMP NOT NULL DEFAULT NOW(),
       updated_at TIMESTAMP NOT NULL DEFAULT NOW()
   );

   CREATE TABLE IF NOT EXISTS resumen_topics (
       ts TIMESTAMP NOT NULL DEFAULT NOW(),
       tareas BIGINT NOT NULL,
       canjes BIGINT NOT NULL,
       emociones BIGINT NOT NULL
   );
   ```

3. **Ejecutar los servicios** con Docker Compose:

   ```bash
   docker compose up -d
   ```

   Esto levantará Zookeeper, Kafka, Kafka UI, Postgres, Mongo, el servicio de inicialización de tópicos, el API Gateway y los dos microservicios.

4. **Probar la API**.  Por defecto, los puertos expuestos son:

   - API Gateway: <http://localhost:8000>
   - MS Puntos: <http://localhost:8001>
   - MS Emociones: <http://localhost:8002>

   Puede acceder a la documentación Swagger de cada uno visitando `/docs` en el respectivo puerto.

5. **Exportar las especificaciones OpenAPI**.  Una vez en ejecución, ejecute:

   ```bash
   make openapi
   ```

   Los archivos JSON se guardarán en `docs/openapi/`.  Puede usar `npx @stoplight/spectral-cli lint` para evaluar las APIs y corregir malas prácticas.

6. **Análisis de code smells**.  Se recomienda instalar `pylint` y ejecutar `make lint` para revisar la calidad del código.  También puede configurar SonarQube usando `sonar-project.properties` si dispone de un servidor Sonar.

## Consideraciones

- **Modularidad**: cada servicio tiene su propio `Dockerfile` y `requirements.txt` para facilitar el desarrollo independiente.
- **Kafka**: los eventos se publican en los tópicos `tareas.completadas`, `canjes.realizados` y `emociones.registradas`.  Los consumidores utilizan grupos de consumo separados para garantizar que cada microservicio procese todos los eventos.
- **Bases de datos**: Postgres persiste los saldos y reportes; Mongo almacena las emociones.  Las credenciales y direcciones se configuran a través de variables de entorno.
- **Escalabilidad**: al estar desacoplados mediante Kafka, los microservicios se pueden replicar horizontalmente para soportar mayor carga.

## Próximos pasos

Para completar la entrega final se sugiere:

1. Añadir más microservicios según el alcance (p.ej. MS Reportes).  El patrón sería similar al de `ms_puntos` y `ms_emociones`.
2. Implementar pruebas unitarias con `pytest` en la carpeta `tests/` de cada servicio.
3. Ejecutar herramientas de análisis dinámico como [OWASP ZAP](https://www.zaproxy.org/) y [k6](https://k6.io/) para evaluar seguridad y rendimiento.
4. Ajustar el diseño de API según los resultados de Spectral/API Linter y añadir paginación, versionado o filtros cuando sea pertinente.

Con esta base tendrá un proyecto funcional que cubre los puntos requeridos en la guía de avance: microservicios implementados, APIs documentadas, diseños DDD y herramientas de evaluación.