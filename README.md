# YPF Ruta
---

## Introducción

YPF Ruta es un sistema de pagos y control de gastos para empresas clientes de
YPF.

Cada una de las 1600 estaciones de servicio que se reparten a lo largo del país
ofrecen este servicio para agilizar el pago de los consumos de empresas mediante
la implementación de una tarjeta para cada conductor.

## Entidades


Los usuarios principales de este sistemas serán:

- **Conductor**: Es el que asiste a una estación de servicio y solicita la carga
de combustible. Cada uno tiene su propia tarjeta YPF Ruta que fue previamente
registrada por una empresa.

- **Empresa**: Empresa que contrata este servicio. Tiene que poder solicitar
tarjetas para sus empleados (que son conductores), opcionalmente asociarle un
presupuesto a cada tarjeta y a su cuenta global. Al final del mes, abonará todo
los consumos registrados. Además, podrá visualizar en *tiempo real* el consumo y
estado de cuenta.

- **Estación de servicio**: Brinda el servicio de carga de combustible e informa
al sistema cada operación. Por limitaciones de conexión, debe poder operar
offline.

Como entidades secundarias tenemos:

- **Surtidor**: Es el punto de contacto del conductor con la estación de servicio.
Un solo conductor puede utilizarlo a la vez. Cada estación de servicio cuenta
con una cantidad fija de surtidores. Registrará la carga de combustible asociada
a una tarjeta y se lo informará a la estación de servicio. Esta conexión siempre
será dentro de la LAN.

- **Hub**: Con el fin de limitar el tráfico y evitar alta latencia, se
implementarán entidades que actuarán como concentradores que agrupan estaciones
de servicio dentro de una región. Cada estación de servicio tendrá configurada
un hub principal y uno de backup para garantizar redundancia.

![topología estaciones hub servidor](images/topología-estaciones-hub-servidor.png)

La conexión desde la estación al hub será por WAN, utilizando el protocolo TCP
para garantizar la entrega de datos de forma ordenada y sin errores. Para permitir
operar de manera offline, todas las operaciones se escribirán en un archivo de log en
cada estación. En caso de perder conexión, se seguirá operando con el archivo
y se enviarán todas las operaciones juntas una vez recuperada. Durante ese
tiempo se pueden generar incumplimientos a los límites establecidos por los
clientes. Se asume que esto será excepcional y que los clientes están informados
sobre este riesgo.

## Herramientas de concurrencia

Los hubs formarán un cluster entre ellos, donde uno actuará como
coordinador/líder. El coordinador se usará como fuente de verdad del estado del
sistema, pero se mantendrá una réplica de datos en cada uno de los hubs. Para la
sincronización de los datos se usará commit en dos fases, este algoritmo requiere
un lider y la elección de líder se implementará con el algoritmo Ring así se
minimizan los mensajes enviados.

Cada hub manejará múltiples conexiones TCP de manera concurrente utilizando el
crate Tokio para lanzar tareas de manera asincrónica, optimizando el uso de recursos.

El líder es quien maneja las operaciones críticas distribuidas, de forma tal que
es el único proceso que se encarga de modificar el estado del sistema. Recibe las
operaciones de todos los otros procesos por medio del socket TcpStream, las encola
y las ejecuta de manera secuencial, asegurando la exclusión mutua distribuida.

## Ejemplo de ejecución

> [!NOTE]  
> Esto es estimativo de cómo se va a terminar implementando, no existen ningún
> ejecutable todavía.

Este diagrama muestra las conexiones para este ejemplo concreto.

![ejemplo de topología](images/ejemplo-topología.png)

## Actores

### `hub`

- Estado interno:

```rs
struct Transaction {
    type: String,
    card_id: u32,
    amount: f32,
}

struct Card {
    card_id: u32,
    driver_id: u32,
    balance: u32,
    limit: u32,
}

struct Company {
    name: String,
    account_limit: u32,
    cards: HashMap<u32, Card>,
    balance: u32,
}

struct Hub {
    hub_ring: Vec<IpAddr>,
    transactions: Vec<Transaction>,
    card_company_mapping: HashMap<u32, u32>, // CardId,  CompanyId
    companies: HashMap<u32, Company>,
    leader: Option<TcpStream>,
    log: File,
    log_mtx: Mutex,
    is_leader: bool,
}
```

- Mensajes que envía y recibe:

  - Recibe `Register {name}` de `company` para crear una compañía.
  - Recibe `RequestNewCard {driver_id, company_id}` de `company` para registrar
  nueva tarjeta.
  - Recibe `GetCards {company_id}` de `company` para devolver las tarjetas de
  esa compañía.
  - Recibe `GetTotalBalance {company_id}` de `company` para devolver los consumos
  totales del mes.
  - Recibe `GetCardBalance {company_id, card_id}` de `company` para devolver los
  consumos del mes de una tarjeta en particular.
  - Recibe `SetAccountLimit {company_id}` de `company` para limitar la cuenta de
  una compañía.
  - Recibe `SetCardLimit {company_id, card_id}` de `company` para limitar una
  tarjeta en particular de una compañía.
  - Recibe `Fill {service_station_id, card_id, amount}` de `service-station`
  para informar la carga de combustible y responde con estado de la operación.
  - Recibe y envía `Election {hub_ids}` de otros hubs para coordinar la
  elección de líder.
  - Recibe y envía `Coordinator {hub_id}` del hub líder.
  - Recibe y envía `Prepare`, `Ready`, `Commit` y `Finished` para la sincronización
  de las réplicas con 2PC.

- Casos de interés:
  - Los hubs se pueden reiniciar y van a mantener la base de datos.
  - Los hubs si pierden conexión a otros hubs, mantendrán las operaciones
  locales y las enviarán una vez que recupera la conexión.
  - Si se cae el hub líder, se asignará un nuevo líder con el algoritmo de Ring.
  Riesgo de pérdida de información si no se llega a replicar en el resto de los
  hubs.

### `service-station`
- Estado interno:

```rust
struct ServiceStation {
    name: String,
    hubs: Vec<TcpStream>,
    dispensers: Vec<TcpStream>,
    logfile: File,
    logfile_mtx: Mutex,
}
```

- Mensajes que envía y recibe:
  - Recibe `Fill {card_id, amount}` del `dispenser` y le responde con la
  respuesta del hub.
  - Envía `Fill {service_station_id, card_id, amount}` al `hub` informando una
  carga para una tarjeta. La operación se escribirá en un archivo local y hasta
  que no se confirma que se haya envíado no se borra del archivo.

- Casos de interés:
  - Si pierde conexión con el hub con el que se está comunicando, se irá rotando
  en una lista con los hubs configurados (no necesariamente todos los hubs
  que existan). En caso de no poder comunicarse con ninguno, se mantendrán las
  operaciones en el archivo de log y se enviarán una vez recuperada la conexión.
  Esto puede generar eventual incumplimiento de los límites.
  - Si se reinicia, se procesarán los mensajes que quedaron en el log al inicio
  del sistema.

### `dispenser`
- Estado interno:
```rust
struct Dispenser {
    service_station: TcpStream,
}
```
- Mensajes que envía y recibe:
  - Recibe `Fill {card_id, amount}` del `service-station` y le responde con la
  respuesta de la estación de servicio.

- Casos de interés:
  - Para simular un surtidor de la vida real, aceptará conexiones de una a la
  vez. Cada dispenser responde a una única estación de servicio. Cada estación
  de servicio tendrá múltiples dispenser.

### `company`
- Estado interno:
```rust
struct Company {
    company_id: u32,
    actions: Option<Vec<String>>,
    msg: String,
}
```
- Mensajes que envía y recibe:
  
  - Envía `Register {name}` al `hub` para crearse.
  - Envía `RequestNewCard {driver_id, company_id}` al `hub` para registrar una
  nueva tarjeta.
  - Envía `GetCards {company_id}` al `hub` para devolver las tarjetas de
  esa compañía.
  - Envía `GetTotalBalance {company_id}` al `hub` para devolver los consumos
  totales del mes.
  - Envía `GetCardBalance {company_id, card_id}` al `hub` para devolver los
  consumos del mes de una tarjeta en particular.
  - Envía `SetAccountLimit {company_id}` al `hub` para limitar la cuenta de
  una compañía.
  - Envía `SetCardLimit {company_id, card_id}` al `hub` para limitar una
  tarjeta en particular de una compañía.

- Casos de interés:
  - Actuará meramente como cliente.
  - Es la interfaz de las empresas cliente con el sistema.
  - Se comunicará con alguno de los hubs para obtener la información, en caso de
  no obtener respuesta se asume que está fuera de servicio y se debe intentar
  con otro hub en servicio.

### `driver`
- Estado interno:
```rust
struct Driver {
    card_id: u32,
    driver_id: u32,
}
```
- Mensajes que envía y recibe:
  - Envía `Fill {card_id, amount}` al `dispenser` y le responde con la
  respuesta de la estación de servicio.

- Casos de interés:
  - Actuará meramente como cliente.
  - En caso de no poder comunicarse con el dispenser, se asumirá que está fuera
  de servicio.

### `hub`

Parámetros:

- `--id`: Id.
- `--name`: Nombre identificatorio.
- `--port`: Puerto donde escuchará peticiones de las estaciones.
- `--hubs`: Direcciones de los hubs.


```text
$ ./hub \
    --id 1 \
    --port 2110 \
    --name cordoba-calamuchita-1 \
    --hubs 127.0.0.1:3312,127.0.0.1:3313,127.0.0.1:3314,127.0.0.1:3315
Starting service...
Server running on port 2110
Connection received from service station "Flo's V8 Café".
...
```

### `service-station`

En cada una de las 1600 estaciones, se iniciará este proceso que enviarán cada
operación a los hubs.

Parámetros:

- `--name`: Nombre identificatorio.
- `--port`: Puerto donde escuchará peticiones de los surtidores.
- `--hubs`: Lista con los hubs a los cuales reportará. Se tomará el primero como
principal y el resto como backup.

```text
$ ./service-station \
    --port 1821 \
    --name "Flo's V8 Café" \
    --hubs 127.0.0.1:2110,127.0.0.1:2111,127.0.0.1:2112
Starting service...
Server running on port 1821
Using 127.0.0.1:2110 as main hub
Using [127.0.0.1:2111, 127.0.0.1:2112] as backup hubs.
Testing main hub connection (127.0.0.1:2110)...
[OK] Connection with root server 127.0.0.1:2110
...
```

### `dispenser`

Representa al surtidor. Mandará las peticiones de los clientes al servidor de la
estación.

Parámetros:

- `--id`: Número identificatorio.
- `--port`: Puerto donde escuchará peticiones de los clientes.
- `--station-server`: Dirección del servidor de la estación.

```text
$ ./dispenser \
    --port 1011 \
    --id 1 \
    --station-server 127.0.0.1:1821
Starting service...
Server running on port 1011
Using 127.0.0.1:1821 as station server
Testing station server connection (127.0.0.1:1821)...
[OK] Connection with station server 127.0.0.1:1821
...
```

### `company`

Cliente que usarán las empresas para interactuar con el sistema.

Parámetros:

- `--company-id`: Identificador de la empresa.
- `--hub-server`: Dirección del hub de consulta.
- `--action`: Acción que solicita la empresa. Valores posibles:
  - `Register`: Registra la empresa para operar.
  - `RequestNewCard`: Solicita el alta de una nueva tarjeta para un conductor.
  - `GetCards`: Devuelve todas las tarjetas registradas.
  - `GetTotalBalance`: Devuelve en tiempo real los consumos totales de ese mes.
  - `GetCardBalance`: Devuelve en tiempo real los consumos de ese mes para una
  tarjeta en particular.
  - `SetAccountLimit`: Define el límite para la cuenta.
  - `SetCardLimit`: Define el límite para alguna de las cuentas.

Ejemplos:

1. Registro de una compañía en el sistema

```text
$ ./company --hub-server 127.0.0.1:3312 \
    --action Register "Coca-Cola"
{
    "success": true,
    "company_name": "Coca-Cola",
    "company_id": 51
}
```

Por simplicidad, no habrá mecanismos de autenticación.

2. Solicitud de tarjetas

```text
$ ./company --hub-server 127.0.0.1:3312 \
    --company-id 51 \
    --action RequestNewCard 331
{
    "success": true,
    "driver_id": 331,
    "card_id": 71862
}
```

```text
$ ./company --hub-server 127.0.0.1:3312 \
    --company-id 51 \
    --action GetCards
[
    {
        "driver_id": 329,
        "card_id": 71713
    },
    {
        "driver_id": 330,
        "card_id": 71791
    },
    {
        "driver_id": 331,
        "card_id": 71862
    }
]

```

3. Consulta de saldos

```text
$ ./company --hub-server 127.0.0.1:3312 \
    --company-id 51 \
    --action GetTotalBalance
{
    "total": 19005,
    "currency": "USD",
    "since": "2025-10-01"
}
```

```text
$ ./company --hub-server 127.0.0.1:3312 \
    --company-id 51 \
    --action GetCardBalance 71862
{
    "total": 181,
    "currency": "USD",
    "since": "2025-10-01"
}
```

4. Establecer límites

```text
$ ./company --hub-server 127.0.0.1:3312 \
    --company-id 51 \
    --action SetAccountLimit 10000
{
    "success": true
}
```

```text
$ ./company --hub-server 127.0.0.1:3312 \
    --company-id 51 \
    --action SetCardLimit 71862 10000
{
    "success": true
}
```

### `driver`

Cliente que usarán los conductores para interactuar con el sistema.

Parámetros:

- `--dispenser-server`: Dirección del surtidor que está usando.
- `--card-id`: Identificador de la tarjeta que está usando.
- `--action`: Acciones disponibles.
  - `FillUp`: Cargar cierta cantidad de litros de combustibles.

```text
$ ./driver --dispenser-server 127.0.0.1:1011 \
    --card-id 71862 \
    --action FillUp 20
{
    "success": true,
    "price": 4.14,
    "amount": 20,
    "total": 82.8,
    "currency": "USD"
}
```

```text
$ ./driver --dispenser-server 127.0.0.1:1011 \
    --card-id 71862 \
    --action FillUp 200000
{
    "success": false,
    "reason": "Company limit reached"
}
```

---

# Entrega final
---


## Introducción

YPF Ruta es un sistema de pagos y control de gastos para empresas clientes de
YPF.

Cada una de las 1600 estaciones de servicio que se reparten a lo largo del país
ofrecen este servicio para agilizar el pago de los consumos de empresas mediante
la implementación de una tarjeta para cada conductor.

## Entidades


Los usuarios principales de este sistemas son:

- **Conductor** (`driver`): Es el que asiste a una estación de servicio y solicita la carga
de combustible. Cada uno tiene su propia tarjeta YPF Ruta que fue previamente
registrada por una empresa.

- **Empresa** (`company`): Empresa que contrata este servicio. Puede solicitar
tarjetas para sus empleados (que son conductores), opcionalmente se le puede asociar un
presupuesto a cada tarjeta y a su cuenta global. Al final del mes, abonará todo
los consumos registrados. Además, puede visualizar en *tiempo real* el consumo y
estado de cuenta.

- **Estación de servicio** (`service_station`): Brinda el servicio de carga de combustible e informa
al sistema cada operación. Por limitaciones de conexión, puede operar offline.

Como entidades secundarias tenemos:

- **Surtidor** (`dispenser`): Es el punto de contacto del conductor con la estación de servicio.
Un solo conductor puede utilizarlo a la vez. Cada estación de servicio cuenta
con una cantidad fija de surtidores. Registrará la carga de combustible asociada
a una tarjeta y se lo informará a la estación de servicio. Esta conexión siempre
será dentro de la LAN.

- **Hub** (`hub`): Con el fin de limitar el tráfico y evitar alta latencia, se
implementarán entidades que actuarán como concentradores que agrupan estaciones
de servicio dentro de una región. Cada estación de servicio tendrá configurada
un hub principal y uno de backup para garantizar redundancia.

![topología estaciones hub servidor](images/topología-estaciones-hub-servidor.png)

La conexión desde la estación al hub es por WAN (aunque en las pruebas locales
se realizan desde una misma máquina), utilizando el protocolo TCP
para garantizar la entrega de datos de forma ordenada y sin errores. Para permitir
operar de manera offline, todas las operaciones se escriben en un archivo de log en
cada estación de servicio. En caso de perder la conexión, se sigue operando con el archivo
y se envían todas las operaciones juntas una vez recuperada. Durante ese
tiempo se pueden generar incumplimientos a los límites establecidos por los
clientes. Se asume que esto será excepcional y que los clientes están informados
sobre este riesgo.

## Herramientas de concurrencia

Los hubs forman un cluster entre ellos, donde uno actuará como
coordinador/líder. El coordinador se usa como fuente de verdad del estado del
sistema, pero se mantiene una réplica de datos en cada uno de los hubs. Para la
sincronización de los datos se usa commit en dos fases, este algoritmo requiere
un lider y la elección de líder se implementa con el algoritmo Ring así se
minimizan los mensajes enviados.

Cuando uno de los hubs se cae, no es posible replicar los datos en todos los hubs,
por eso, se le informa a la estación de servicio que no se pudo procesar la operación
y la estación de servicio se encarga de envíar nuevamente la solicitud. De todas
formas, al driver se le informa el total de su operación para que el sistema pueda
seguir operando. Hay operaciones que no requieren commit, por ejemplo las consultas
de datos (balances, límites, tarjetas), las operaciones fallidas (intento de carga
que excede el límite). Estas operaciones siempre se van a poder procesar y no
requieren reintentos (salvo por errores de conexión). En caso de lograr consenso,
cada uno de los hubs escribirá en su log la operación procesada. Este log sirve
como bitácora (es decir poder ver todas las operaciones realizadas, brindando así
trazabilidad del estado del sistema) como también para reconstruir el estado de
los hubs en caso de reinicio de sistema.

Cada hub maneja múltiples conexiones TCP de manera concurrente utilizando el
crate Tokio para lanzar tareas de manera asincrónica, optimizando el uso de recursos,
además, cada conexión se guarda en un hashmap para ser reutilizadas en próximos
mensajes y solo se resetea en caso de caída de conexión.

El líder es quien maneja las operaciones críticas distribuidas, de forma tal que
es el único proceso que se encarga de modificar el estado del sistema. Recibe las
operaciones de todos los otros procesos por medio del socket TcpStream, las encola
y las ejecuta de manera secuencial, asegurando la exclusión mutua distribuida.


## Actores

### `hub`

- Estado interno:

```rs
struct Transaction {
    type: String,
    card_id: u32,
    amount: f32,
}

struct Card {
    card_id: u32,
    driver_id: u32,
    balance: u32,
    limit: u32,
}

struct Company {
    name: String,
    account_limit: u32,
    cards: HashMap<u32, Card>,
    balance: u32,
}

struct Hub {
    hub_ring: Vec<IpAddr>,
    transactions: Vec<Transaction>,
    card_company_mapping: HashMap<u32, u32>, // CardId,  CompanyId
    companies: HashMap<u32, Company>,
    leader: Option<TcpStream>,
    log: File,
    log_mtx: Mutex,
    is_leader: bool,
}
```

- Mensajes que envía y recibe:

  - Recibe `Register {name}` de `company` para crear una compañía.
  - Recibe `RequestNewCard {driver_id, company_id}` de `company` para registrar
  nueva tarjeta.
  - Recibe `GetCards {company_id}` de `company` para devolver las tarjetas de
  esa compañía.
  - Recibe `GetTotalBalance {company_id}` de `company` para devolver los consumos
  totales del mes.
  - Recibe `GetCardBalance {company_id, card_id}` de `company` para devolver los
  consumos del mes de una tarjeta en particular.
  - Recibe `SetAccountLimit {company_id}` de `company` para limitar la cuenta de
  una compañía.
  - Recibe `SetCardLimit {company_id, card_id}` de `company` para limitar una
  tarjeta en particular de una compañía.
  - Recibe `Fill {service_station_id, card_id, amount}` de `service-station`
  para informar la carga de combustible y responde con estado de la operación.
  - Recibe y envía `Election {hub_ids}` de otros hubs para coordinar la
  elección de líder.
  - Recibe y envía `Coordinator {hub_id}` del hub líder.
  - Recibe y envía `Prepare`, `Ready`, `Commit` y `Finished` para la sincronización
  de las réplicas con 2PC.

- Casos de interés:
  - Los hubs se pueden reiniciar y van a mantener la base de datos.
  - Los hubs si pierden conexión a otros hubs, mantendrán las operaciones
  locales y las enviarán una vez que recupera la conexión.
  - Si se cae el hub líder, se asignará un nuevo líder con el algoritmo de Ring.
  Riesgo de pérdida de información si no se llega a replicar en el resto de los
  hubs.

### `service-station`
- Estado interno:

```rust
struct ServiceStation {
    name: String,
    hubs: Vec<TcpStream>,
    dispensers: Vec<TcpStream>,
    logfile: File,
    logfile_mtx: Mutex,
}
```

- Mensajes que envía y recibe:
  - Recibe `Fill {card_id, amount}` del `dispenser` y le responde con la
  respuesta del hub.
  - Envía `Fill {service_station_id, card_id, amount}` al `hub` informando una
  carga para una tarjeta. La operación se escribirá en un archivo local y hasta
  que no se confirma que se haya envíado no se borra del archivo.

- Casos de interés:
  - Si pierde conexión con el hub con el que se está comunicando, se irá rotando
  en una lista con los hubs configurados (no necesariamente todos los hubs
  que existan). En caso de no poder comunicarse con ninguno, se mantendrán las
  operaciones en el archivo de log y se enviarán una vez recuperada la conexión.
  Esto puede generar eventual incumplimiento de los límites.
  - Si se reinicia, se procesarán los mensajes que quedaron en el log al inicio
  del sistema.

### `dispenser`
- Estado interno:
```rust
struct Dispenser {
    service_station: TcpStream,
}
```
- Mensajes que envía y recibe:
  - Recibe `Fill {card_id, amount}` del `service-station` y le responde con la
  respuesta de la estación de servicio.

- Casos de interés:
  - Para simular un surtidor de la vida real, aceptará conexiones de una a la
  vez. Cada dispenser responde a una única estación de servicio. Cada estación
  de servicio tendrá múltiples dispenser.

### `company`
- Estado interno:
```rust
struct Company {
    company_id: u32,
    actions: Option<Vec<String>>,
    msg: String,
}
```
- Mensajes que envía y recibe:
  
  - Envía `Register {name}` al `hub` para crearse.
  - Envía `RequestNewCard {driver_id, company_id}` al `hub` para registrar una
  nueva tarjeta.
  - Envía `GetCards {company_id}` al `hub` para devolver las tarjetas de
  esa compañía.
  - Envía `GetTotalBalance {company_id}` al `hub` para devolver los consumos
  totales del mes.
  - Envía `GetCardBalance {company_id, card_id}` al `hub` para devolver los
  consumos del mes de una tarjeta en particular.
  - Envía `SetAccountLimit {company_id}` al `hub` para limitar la cuenta de
  una compañía.
  - Envía `SetCardLimit {company_id, card_id}` al `hub` para limitar una
  tarjeta en particular de una compañía.

- Casos de interés:
  - Actuará meramente como cliente.
  - Es la interfaz de las empresas cliente con el sistema.
  - Se comunicará con alguno de los hubs para obtener la información, en caso de
  no obtener respuesta se asume que está fuera de servicio y se debe intentar
  con otro hub en servicio.

### `driver`
- Estado interno:
```rust
struct Driver {
    card_id: u32,
    driver_id: u32,
}
```
- Mensajes que envía y recibe:
  - Envía `Fill {card_id, amount}` al `dispenser` y le responde con la
  respuesta de la estación de servicio.

- Casos de interés:
  - Actuará meramente como cliente.
  - En caso de no poder comunicarse con el dispenser, se asumirá que está fuera
  de servicio.

## Ejemplo de ejecución

Este diagrama muestra las conexiones para este ejemplo concreto.

![ejemplo de topología](images/ejemplo-topología.png)

### `hub`

Parámetros:

- `--id`: Id.
- `--name`: Nombre identificatorio.
- `--port`: Puerto donde escuchará peticiones de las estaciones.
- `--hubs`: Direcciones de los hubs en orden.


```bash
cargo run --bin hub -- \ 
    --id 1 \ 
    --port 1401 \ 
    --name test-1 \ 
    --hubs 127.0.0.1:1402,127.0.0.1:1403

cargo run --bin hub -- \ 
    --id 2 \ 
    --port 1402 \ 
    --name test-2 \ 
    --hubs 127.0.0.1:1403,127.0.0.1:1401

cargo run --bin hub -- \ 
    --id 3 \ 
    --port 1403 \ 
    --name test-3 \ 
    --hubs 127.0.0.1:1401,127.0.0.1:1402
```

### `service-station`

En cada una de las 1600 estaciones, se iniciará este proceso que enviaráncada
operación a los hubs.

Parámetros:

- `--name`: Nombre identificatorio.
- `--port`: Puerto donde escuchará peticiones de los surtidores.
- `--hubs`: Lista con los hubs a los cuales reportará. Se tomará el primero como
principal y el resto como backup.

```bash
cargo run --bin service_station --  \ 
    --port 1301 \ 
    --name "s-test-1" \ 
    --hubs 127.0.0.1:1401
...
```

### `dispenser`

Representa al surtidor. Mandará las peticiones de los clientes al servidor de la
estación.

Parámetros:

- `--id`: Número identificatorio.
- `--port`: Puerto donde escuchará peticiones de los clientes.
- `--station-server`: Dirección del servidor de la estación.

```bash
cargo run --bin service_station -- \ 
    --port 1201 \ 
    --id 1 \ 
    --station-server 127.0.0.1:1301
```

### `company`

Cliente que usarán las empresas para interactuar con el sistema.

Parámetros:

- `--company-id`: Identificador de la empresa.
- `--hub-server`: Dirección del hub de consulta.
- `--action`: Acción que solicita la empresa. Valores posibles:
  - `Register`: Registra la empresa para operar.
  - `RequestNewCard`: Solicita el alta de una nueva tarjeta para un conductor.
  - `GetCards`: Devuelve todas las tarjetas registradas.
  - `GetTotalBalance`: Devuelve en tiempo real los consumos totales de ese mes.
  - `GetCardBalance`: Devuelve en tiempo real los consumos de ese mes para una
  tarjeta en particular.
  - `SetAccountLimit`: Define el límite para la cuenta.
  - `SetCardLimit`: Define el límite para alguna de las cuentas.

Ejemplos:

1. Registro de una compañía en el sistema

```bash
cargo run --bin company -- \ 
    --hub-server 127.0.0.1:1401 \ 
    --action Register "Coca-Cola"
```
```json
{
    "company_name": "Coca-Cola",
    "company_id": 1
}
```

Por simplicidad, no hay mecanismos de autenticación.

2. Solicitud de tarjetas

```bash
cargo run --bin company -- \ 
    --hub-server 127.0.0.1:1401 \ 
    --company-id 1 \ 
    --action RequestNewCard 331
```
```json
{
    "driver_id": 331,
    "card_id": 1
}
```

```bash
cargo run --bin company -- \ 
    --hub-server 127.0.0.1:1401 \ 
    --company-id 1 \ 
    --action GetCards
```
```json
[
    {
        "driver_id": 331,
        "card_id": 1
    },
]

```

3. Consulta de saldos

```bash
cargo run --bin company -- \ 
    --hub-server 127.0.0.1:1401 \ 
    --company-id 1 \ 
    --action GetTotalBalance
```
```json
{
    "total": 0.0,
    "currency": "USD",
}
```

```bash
cargo run --bin company -- \ 
    --hub-server 127.0.0.1:1401 \ 
    --company-id 1 \ 
    --action GetCardBalance 1
```
```json
{
    "total": 0.0,
    "currency": "USD",
}
```

4. Establecer límites

```bash
cargo run --bin company -- \ 
    --hub-server 127.0.0.1:1401 \ 
    --company-id 1 \ 
    --action SetAccountLimit 10000
```
```json
{
    "success": true
}
```

```bash
cargo run --bin company -- \ 
    --hub-server 127.0.0.1:1401 \ 
    --company-id 1 \ 
    --action SetCardLimit 1 10000
```
```json
{
    "success": true
}
```

### `driver`

Cliente que usarán los conductores para interactuar con el sistema.

Parámetros:

- `--dispenser-server`: Dirección del surtidor que está usando.
- `--card-id`: Identificador de la tarjeta que está usando.
- `--action`: Acciones disponibles.
  - `FillUp`: Cargar cierta cantidad de litros de combustibles.

```bash
cargo run --bin driver -- \ 
    --dispenser-server 127.0.0.1:1201 \ 
    --card-id 1 \ 
    --action FillUp 20
```
```json
{
    "success": true,
    "price": 4.14,
    "amount": 20,
    "total": 82.8,
    "currency": "USD"
}
```

```bash
cargo run --bin driver -- \ 
    --dispenser-server 127.0.0.1:1201 \ 
    --card-id 1 \ 
    --action FillUp 200000
```
```json
{
    "success": false,
    "reason": "Company limit reached"
}
```
