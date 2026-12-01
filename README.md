# Sistema de Gestión Distribuida de Recursos de Borde

Prototipo distribuido para el monitoreo continuo de telemetría (CPU, RAM disponible y ancho de banda) y la orquestación transaccional de recursos en nodos de borde. Implementa comunicación síncrona sobre **gRPC**, mensajería asíncrona durable en **RabbitMQ 3.13**, elección automática de líder mediante el **algoritmo Bully**, ordenamiento causal con **relojes lógicos de Lamport**, transacciones distribuidas con el **patrón Saga** y persistencia replicada en **MongoDB Replica Set (`rs-taller`)** sobre una red privada **Tailscale**.

**Universidad Distrital Francisco José de Caldas — Facultad Tecnológica**  
**Asignatura:** Sistemas Distribuidos Modernos · **Docente:** Oscar Espejo Mojica · **Diciembre de 2026**

### Equipo de desarrollo

- Cristian Mauricio Salgado Romero — `20262678041`
- Valentina Murcia Tapias — `20262678026`
- Cristian Daniel Feo Patarroyo — `20262678071`
- Ana Marcela Sánchez Escobar — `20262678098`
- Natalia Herrera Gómez — `20262678006`

---

## 1. Arquitectura y topología de nodos

El sistema opera sobre cinco máquinas virtuales **Ubuntu Server 26.04.1 LTS** (sin entorno gráfico) interconectadas exclusivamente mediante una tailnet privada de **Tailscale** (`100.x.y.z`), aplicando una estrategia CAP híbrida: **CP** para el inventario transaccional, Sagas y liderazgo único, y **AP / consistencia eventual** para el flujo de telemetría y caché local en el borde.

| Nodo       | Integrante       | IP Tailscale     | Red física               | Componentes / Contenedores                                                    | RAM  |
| :--------- | :--------------- | :--------------- | :----------------------- | :---------------------------------------------------------------------------- | :--: |
| **Nodo 1** | Cristian Salgado | `100.124.175.89` | Externa (red doméstica)  | `pf-coordinator` (Respaldo / Bully, `NODE_ID=1`) + MongoDB (`rs-taller`)      | 3 GB |
| **Nodo 2** | Cristian Feo     | `100.118.94.6`   | Externa / Tailscale      | `pf-agent` (`NODE_ID=2`)                                                      | 2 GB |
| **Nodo 3** | Natalia Herrera  | `100.98.174.25`  | Local (portátil en aula) | `pf-agent` (`NODE_ID=3`) + MongoDB (`rs-taller`)                              | 3 GB |
| **Nodo 4** | Ana Sánchez      | `100.72.188.70`  | Externa / Tailscale      | `pf-coordinator` (Líder inicial / Bully, `NODE_ID=4`) + MongoDB (`rs-taller`) | 3 GB |
| **Nodo 5** | Valentina Murcia | `100.97.229.3`   | Externa / Tailscale      | `pf-broker` (RabbitMQ 3.13)                                                   | 3 GB |

### Decisiones técnicas clave

- **Plano síncrono (`gRPC`):** Contrato definido en `contracts/system.proto` (`distribuidos.edge`). Expone `CoordinatorService` (puerto `50051`) y `AgentService` (puerto `50052`) con timeouts estrictos (`3.0 s` en operaciones regulares y `2.0 s` en control Bully) y _exponential backoff_ en los agentes (`1 s → 2 s → 4 s → 8 s`, tope `16 s`).
- **Plano asíncrono (`RabbitMQ 3.13`):** Colas durables `metrics`, `allocations` y `failover` con persistencia en disco (`delivery_mode=2`), _Publisher Confirms_, `prefetch_count=30` y confirmación manual (`auto_ack=False`) tras validación de idempotencia por `event_id` (UUID v4).
- **Coordinación y orden causal:** Elección Bully entre Nodo 4 y Nodo 1 (`HEARTBEAT_TIMEOUT=6.0 s`, latidos cada `2.0 s`). El líder activo agrupa eventos en ventanas de `2.0 s` (`ORDER_WINDOW_SECONDS`) y ordena determinísticamente por `(cola, lamport_ts, node_id)`.
- **Persistencia y Sagas:** Replica Set `rs-taller` (3 miembros: Nodos 1, 3 y 4) sobre la base de datos `edge_resources_db` (colecciones `sagas` y `allocations`) con `WriteConcern(w="majority", wtimeout=5000)`. Ante pérdida de quórum, el coordinador ejecuta compensación (`ReleaseResource`) y persiste el estado en `/tmp/saga_states.log`.

---

## 2. Estructura del repositorio

```text
proyecto-final-sistemas-distribuidos/
├── agent/                  # Servicio pf-agent (telemetría, caché local, AgentService gRPC y backoff AMQP)
├── broker/                 # Configuración de RabbitMQ 3.13 y script de inicialización de colas durables
├── contracts/              # Contrato gRPC (system.proto) y esquema de eventos JSON
├── coordinator/            # Servicio pf-coordinator (elección Bully, Lamport, Saga y trigger_saga.py)
├── logs_evidencias/        # Volcados de logs y evidencias recolectadas en pruebas funcionales y de caos
├── scripts/                # test_lamport_idempotency.py y benchmark.py (latencias N=30)
├── docker-compose.yml      # Definición de servicios pf-broker, pf-coordinator y pf-agent
├── .env.example            # Plantilla de variables de entorno (credenciales, IPs Tailscale y NODE_ID)
├── .gitignore              # Exclusión de .env, llaves privadas (*.pem, *.key, id_ed25519*) y temporales
└── README.md               # Guía reproducible de despliegue, seguridad y matriz de pruebas
```

---

## 3. Prerrequisitos y controles de seguridad operativa

1. **Conectividad privada:** Todas las VMs deben estar unidas a la misma tailnet de Tailscale. Ningún puerto de servicio (`22`, `5672`, `15672`, `27017`, `50051`, `50052`) se expone a Internet pública.
2. **Docker y Docker Compose v2:** Instalados en las cinco VMs con permisos para el usuario no-root.
3. **SSH solo por clave pública:** Autenticación por contraseña deshabilitada en las cinco VMs mediante `/etc/ssh/sshd_config.d/00-no-password.conf` (`PasswordAuthentication no` y `KbdInteractiveAuthentication no`).
4. **Gestión de secretos local:** Las credenciales del broker (`RABBITMQ_USER`, `RABBITMQ_PASS`) no están codificadas en el repositorio; deben inyectarse en un archivo `.env` local excluido por `.gitignore`.
5. **MongoDB Replica Set (`rs-taller`):** Instalado y enlazado a la IP Tailscale en los Nodos 1, 3 y 4. Verificar quórum antes de iniciar pruebas:
   ```bash
   mongosh --quiet --eval "rs.status().members.forEach(m => print(m.name + ' -> ' + m.stateStr + ' (health=' + m.health + ')'))"
   ```

---

## 4. Despliegue reproducible

Ejecutar estos pasos en cada máquina virtual según el rol asignado en la tabla de topología:

### Paso 1 — Clonar el repositorio y crear `.env`

```bash
git clone <https://github.com/Cr15t14S/proyecto-final-sistemas-distribuidos>
cd proyecto-final-sistemas-distribuidos
cp .env.example .env
nano .env
```

Configurar en `.env` las credenciales privadas de RabbitMQ, la IP del broker (`100.97.229.3`), la URI del Replica Set `rs-taller`, la lista de candidatos Bully (`COORDINATOR_CANDIDATES`) y el `NODE_ID` propio de cada nodo (`1`, `2`, `3` o `4`).

### Paso 2 — Levantar el contenedor según el rol del nodo

- **Nodo 5 — Broker RabbitMQ:**
  ```bash
  docker compose up -d --build broker
  ```
- **Nodos 1 y 4 — Coordinadores (Bully + Saga + Consumidor AMQP):**
  ```bash
  docker compose up -d --build coordinator
  ```
- **Nodos 2 y 3 — Agentes de borde:**
  ```bash
  docker compose up -d --build agent
  ```

### Paso 3 — Verificar arranque saludable

```bash
docker compose ps
docker compose logs --tail=20
```

En operación nominal, el Nodo 4 asume el liderazgo (`[BULLY-VICTORIA]`), el Nodo 1 queda en modo respaldo (`[BULLY-SEGUIDOR]`) y los Nodos 2 y 3 confirman métricas tanto por gRPC (`[gRPC-OK]`) como por RabbitMQ (`[BROKER-CONFIRMED]`).

---

## 5. Guía de verificación y matriz de pruebas

### 5.1 Pruebas funcionales

- **Saga exitosa (`COMPLETADA` y replicada con `w:majority`):**
  ```bash
  docker compose exec coordinator python trigger_saga.py \
    --resource GPU-NODO2 --node-id 2 --agent-addr 100.118.94.6:50052 --units 10
  ```
- **Saga compensada por fallo inducido en Paso 2 (`COMPENSADA`):**
  ```bash
  docker compose exec coordinator python trigger_saga.py \
    --resource GPU-NODO2 --node-id 2 --agent-addr 100.118.94.6:50052 --units 25 --fail-db
  ```
- **Ordenamiento causal con Lamport, desempate por `node_id` e idempotencia:**
  ```bash
  docker compose run --rm --no-deps -v "$(pwd)/scripts:/scripts" coordinator \
    python /scripts/test_lamport_idempotency.py
  ```
  Luego confirmar en el coordinador líder (`docker compose logs --tail=20 coordinator`) el procesamiento ordenado `(L=8990, nodo=2) → (L=8990, nodo=3) → (L=9000, nodo=3)` y el mensaje `[IDEMPOTENCIA] Evento duplicado descartado`.
- **Inspección de caché local en agentes (Nodo 2 o Nodo 3):**
  ```bash
  docker compose exec agent cat /tmp/agent_cache.json
  ```

### 5.2 Benchmark de latencia (`N = 30` muestras)

Ejecutar desde el Nodo 1 (red externa) y/o Nodo 3 (portátil en aula) para medir gRPC, RabbitMQ `publish + confirm`, MongoDB `w:majority` y RTT TCP hacia los 5 nodos:

```bash
docker compose run --rm --no-deps -e PYTHONPATH=/app -v "$(pwd)/scripts:/scripts" coordinator \
  python -W ignore /scripts/benchmark.py
```

### 5.3 Pruebas de caos y tolerancia a fallos

1. **Caos 1 — Partición de red en agente (`iptables` en Nodo 3):**
   ```bash
   # Inyectar partición sin cortar SSH (puerto 22)
   sudo iptables -I DOCKER-USER 1 -p tcp -m multiport --dports 50051,5672 -j DROP
   # Observar backoff, retención en /tmp/agent_cache.json y luego restaurar
   sudo iptables -D DOCKER-USER -p tcp -m multiport --dports 50051,5672 -j DROP
   ```
2. **Caos 2 — Caída del coordinador líder (Nodo 4):**
   ```bash
   docker compose stop coordinator   # Nodo 1 asume liderazgo por Bully tras ~6-7 s
   docker compose start coordinator  # Nodo 4 recupera liderazgo y Nodo 1 hace step-down
   ```
3. **Caos 3 — Caída real de MongoDB (elección de `PRIMARY` y pérdida de quórum):**
   ```bash
   # Parte A: detener mongod en el PRIMARY (Nodo 1) y verificar elección automática (2/3 activos)
   sudo systemctl stop mongod
   # Parte B: detener mongod también en Nodo 3 (1/3 activo -> ReplicaSetNoPrimary)
   # Disparar Saga real (simulate_db_failure=False) y validar compensación en /tmp/saga_states.log
   # Restaurar en ambos nodos:
   sudo systemctl start mongod
   ```
4. **Caos 4 — Caída temporal del broker RabbitMQ (Nodo 5):**
   ```bash
   docker compose stop broker   # Agentes mantienen gRPC y acumulan eventos con backoff exponencial
   docker compose start broker  # Drenaje completo con Publisher Confirms y reanudación de ACK
   ```

---

## 6. Recuperación tras reinicio de una VM

Si una máquina virtual con MongoDB se reinicia y `mongod` arranca antes que la interfaz Tailscale, ejecutar en el nodo afectado:

```bash
tailscale ip -4
sudo systemctl start mongod
cd ~/proyecto-final-sistemas-distribuidos && docker compose up -d
```
