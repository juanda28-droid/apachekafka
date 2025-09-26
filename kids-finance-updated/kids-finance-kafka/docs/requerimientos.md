# Requerimientos Funcionales y Relación con ODS

## Visión General

La aplicación **Kids&nbsp;Finance** motiva a niñas y niños a completar tareas, ahorrar puntos y canjear recompensas.  A través de un conjunto de microservicios desacoplados se registran eventos (tareas completadas, canjes realizados, emociones registradas) y se almacenan saldos y emociones de manera persistente.

El diseño sigue principios de **Domain‑Driven Design (DDD)** y se implementa con **arquitectura orientada a eventos** (Kafka) para desacoplar productor y consumidor.  La API de comandos y consultas se expone a través de un *API Gateway* mientras que los microservicios de dominio realizan la lógica de negocio.

## Historias de Usuario

| ID | Historia de Usuario | ODS relacionado | Servicio afectado |
|---|---|---|---|
| **H1** | Como **niño/a** quiero registrar la finalización de una tarea para ganar puntos y ver mi progreso. | **ODS&nbsp;4**: Educación de calidad (fomentar hábitos responsables) | API Gateway, MS&nbsp;Puntos |
| **H2** | Como **madre/padre** quiero consultar el saldo de puntos de mi hijo/a para ayudarle a decidir cuándo canjear. | **ODS&nbsp;8**: Trabajo decente y crecimiento económico (educación financiera) | API Gateway, MS&nbsp;Puntos |
| **H3** | Como **niño/a** quiero canjear mis puntos por una recompensa cuando tenga suficiente saldo. | **ODS&nbsp;12**: Producción y consumo responsables (gestión de recursos personales) | API Gateway, MS&nbsp;Puntos |
| **H4** | Como **niño/a** quiero registrar cómo me sentí al realizar una tarea para reflexionar sobre mis emociones. | **ODS&nbsp;3**: Salud y bienestar (salud emocional) | API Gateway, MS&nbsp;Emociones |
| **H5** | Como **madre/padre** quiero consultar las emociones asociadas a una tarea para entender la experiencia de mi hijo/a. | **ODS&nbsp;3** | API Gateway, MS&nbsp;Emociones |
| **H6** | Como **maestro/a** quiero obtener un reporte de actividades recientes para medir el compromiso de la clase. | **ODS&nbsp;4** | API Gateway |
| **H7** | Como **desarrollador/a** quiero que el sistema mantenga una separación clara entre lógica de dominio y APIs de transporte. | **ODS&nbsp;9**: Industria, innovación e infraestructura | Todos |
| **H8** | Como **operador/a de DevOps** quiero poder escalar los microservicios de manera independiente según la carga. | **ODS&nbsp;9** | Todos |
| **H9** | Como **analista** quiero asegurarme de que la API cumple buenas prácticas de diseño y seguridad. | **ODS&nbsp;17**: Alianzas para lograr los objetivos (interoperabilidad) | API Gateway |
| **H10** | Como **niño/a** quiero recibir retroalimentación inmediata cuando intento canjear puntos pero mi saldo es insuficiente. | **ODS&nbsp;4** | API Gateway, MS&nbsp;Puntos |

### Trazabilidad

- **H1 → MS&nbsp;Puntos**: se genera un evento `tareas.completadas`; el microservicio suma puntos en la tabla `saldos`.
- **H2 → API Gateway**: realiza la lectura del saldo en PostgreSQL a través de `/saldos/{cuentaId}`.
- **H3 → MS&nbsp;Puntos**: se genera un evento `canjes.realizados`; el microservicio intenta restar puntos y valida saldo.
- **H4 → MS&nbsp;Emociones**: se genera un evento `emociones.registradas`; el microservicio persiste la emoción en MongoDB.
- **H5 → API Gateway**: consulta `/emociones/{tareaId}` para recuperar las emociones almacenadas.
- **H6 → API Gateway**: consulta `/reportes/ultimos` para obtener los diez últimos resúmenes agregados por MS&nbsp;Reportes (fuera del alcance de esta entrega).

## Objetivos de Desarrollo Sostenible (ODS)

La aplicación busca contribuir a los siguientes ODS:

1. **ODS&nbsp;3 – Salud y bienestar**: fomentar la reflexión emocional tras cada tarea, promoviendo el bienestar mental.
2. **ODS&nbsp;4 – Educación de calidad**: enseñar a niños y niñas hábitos de responsabilidad y administración del tiempo y de sus recursos.
3. **ODS&nbsp;8 – Trabajo decente y crecimiento económico**: introducir conceptos básicos de finanzas personales a temprana edad.
4. **ODS&nbsp;12 – Producción y consumo responsables**: incentivar el uso responsable de los puntos acumulados y su relación con el esfuerzo.
5. **ODS&nbsp;9 – Industria, innovación e infraestructura**: se implementa una arquitectura de microservicios escalable y resiliente.
6. **ODS&nbsp;17 – Alianzas para lograr los objetivos**: se utilizan estándares abiertos (OpenAPI, Kafka) que facilitan la interoperabilidad.

## Esquema de Microservicios

El sistema consta de tres servicios principales:

1. **API Gateway**: expone la API REST pública.  Publica eventos en Kafka y consulta las bases de datos para respuestas sincrónicas.
2. **MS Puntos**: escucha los tópicos `tareas.completadas` y `canjes.realizados` para modificar la tabla `saldos` en PostgreSQL.  Expone un endpoint de lectura de saldo y un chequeo de salud.
3. **MS Emociones**: escucha `emociones.registradas` y persiste los documentos en MongoDB.  Expone un endpoint para listar las emociones de una tarea y un chequeo de salud.

Cada servicio es autónomo y puede escalarse de manera independiente.  Las comunicaciones entre servicios se realizan exclusivamente mediante eventos de Kafka.