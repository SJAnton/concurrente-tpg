/// Identificadores de entidades
type PumpId = u64;
type StationId = u64;
type HubId = u64;
type CompanyId = u64;
type VehicleId = u64;
type SaleId = u128;
type Timestamp = u64;

// =====================================================
// MENSAJES DEL SISTEMA
// =====================================================

/// Registro de una venta individual generada por un surtidor.
struct SaleRecord {
    sale_id: SaleId,
    pump_id: PumpId,
    station_id: StationId,
    vehicle_id: VehicleId,
    liters: f64,
    price_per_liter: f64,
    timestamp: Timestamp,
}

/// Batch de ventas agrupadas por una estación.
struct StationBatch {
    station_id: StationId,
    sales: Vec<SaleRecord>,
}

/// Solicitud de actualización de límites (por empresa o vehículo).
struct LimitUpdate {
    company_id: CompanyId,
    vehicle_id: Option<VehicleId>,
    new_limit: f64,
}

/// Mensaje de confirmación desde la estación al surtidor.
struct AckToPump {
    sale_id: SaleId,
    accepted: bool,
}

/// Petición de commit distribuido enviada desde un Hub al Central.
struct CommitRequest {
    commit_id: u64,
    hub_id: HubId,
    sales: Vec<SaleRecord>,
}

/// Fases de comit de dos fases. Confirma o cancela transacciones de manera atomica(2PC)
enum TwoPhaseMessage {
    Prepare { commit_id: u64 },
    Vote { commit_id: u64, ok: bool },
    Commit { commit_id: u64 },
    Abort { commit_id: u64 },
}

/// Heartbeat (UDP?).
struct Heartbeat {
    node_id: u64,
    timestamp: Timestamp,
}

// =====================================================
// ESTADO DE LOS ACTORES
// =====================================================

/// Estado interno de un surtidor (Pump)
struct PumpState {
    id: PumpId,
    station_id: StationId,
    local_seq: u64, // Contador local de operaciones. Para saber si faltan transacciones aunque no hay coneccion de red
}

/// Estado interno de una estación.
struct StationState {
    id: StationId,
    pumps: Vec<PumpId>,
    pending_sales: Vec<SaleRecord>,
    journal_offset: u64,
    limits: std::collections::HashMap<VehicleId, f64>,
    online: bool,
}

/// Estado interno de un hub regional.
struct HubState {
    id: HubId,
    stations: Vec<StationId>,
    leader: Option<HubId>,
    uncommitted_sales: Vec<SaleRecord>,
}

/// Estado interno del nodo central.
struct CentralState {
    companies: std::collections::HashMap<CompanyId, CompanyAccount>,
    pending_commits: std::collections::HashMap<u64, CommitState>,
}

/// Estado interno del administrador / consola.
struct AdminState {
    connected_companies: Vec<CompanyId>,
}

// =====================================================
// ACTORES
// =====================================================

/// Actor genérico: todos los actores tienen un canal
/// y ejecutan un loop recibiendo y procesando mensajes.
trait Actor {
    fn start(&mut self);
    fn handle_message(&mut self, msg: Message);
}

/// Tipos de mensajes posibles en el sistema.
enum Message {
    SaleRecord(SaleRecord),
    StationBatch(StationBatch),
    LimitUpdate(LimitUpdate),
    AckToPump(AckToPump),
    CommitRequest(CommitRequest),
    TwoPhase(TwoPhaseMessage),
    Heartbeat(Heartbeat),
    Internal(String),
}

// -----------------------------------------------------

/// Actor: Surtidor
/// Finalidad: registrar ventas y enviarlas a la estación.
struct PumpActor {
    state: PumpState,
}

impl Actor for PumpActor {
    fn start(&mut self) {
        // loop de recepción
        // - espera StartFuel y EndFuel (input local)
        // - construye SaleRecord
        // - envía a StationActor vía TCP
    }
    fn handle_message(&mut self, msg: Message) {
        match msg {
            Message::AckToPump(ack) => {
                // actualiza estado local, marca venta como confirmada
            }
            _ => {}
        }
    }
}

// -----------------------------------------------------

/// Actor: Estación
/// Finalidad: validar ventas localmente, persistirlas, agrupar y enviar a hub.
struct StationActor {
    state: StationState,
}

impl Actor for StationActor {
    fn start(&mut self) {
        // loop principal
        // - recibe SaleRecord desde pumps
        // - verifica límites
        // - guarda en journal local
        // - si online: agrupa y envía a HubActor
        // - si offline: acumula hasta reconexión
    }
    fn handle_message(&mut self, msg: Message) {
        match msg {
            Message::SaleRecord(sale) => {
                // validar y almacenar
            }
            Message::LimitUpdate(update) => {
                // actualizar cache de límites
            }
            Message::Heartbeat(_) => {
                // detectar reconexión
            }
            _ => {}
        }
    }
}

// -----------------------------------------------------

/// Actor: Hub regional
/// Finalidad: coordinar estaciones de la región, realizar commits y elección de líder.
struct HubActor {
    state: HubState,
}

impl Actor for HubActor {
    fn start(&mut self) {
        // loop principal:
        // - recibe StationBatch
        // - agrega a buffer regional
        // - envía CommitRequest al Central
        // - participa en elección de líder si es necesario
    }
    fn handle_message(&mut self, msg: Message) {
        match msg {
            Message::StationBatch(batch) => {
                // agregar a buffer
            }
            _ => {}
        }
    }
}

// -----------------------------------------------------

/// Actor: Central / Facturación
/// Finalidad: manejar commits, cuentas y límites globales.
struct CentralActor {
    state: CentralState,
}

impl Actor for CentralActor {
    fn start(&mut self) {
        // loop principal:
        // - recibe CommitRequest
        // - ejecuta protocolo 2PC
        // - actualiza balances y confirma commits
    }
    fn handle_message(&mut self, msg: Message) {
        match msg {
            Message::CommitRequest(req) => {
                // iniciar 2PC (Prepare)
            }
            Message::TwoPhase(phase) => {
                // procesar commit o abort
            }
            _ => {}
        }
    }
}

// -----------------------------------------------------

/// Actor: Administrador (consola de empresa)
/// Finalidad: visualizar gastos y enviar límites nuevos.
struct AdminActor {
    state: AdminState,
}

impl Actor for AdminActor {
    fn start(&mut self) {
        // loop:
        // - recibe eventos desde Central o Hub
        // - actualiza dashboard / CLI
        // - envía LimitUpdate según input del usuario
    }
    fn handle_message(&mut self, msg: Message) {
        match msg {
            Message::LimitUpdate(update) => {
                // reenviar a Central
            }
            _ => {}
        }
    }
}

// =====================================================
// ESTRUCTURAS DE APOYO
// =====================================================

/// Representa una cuenta de empresa con múltiples vehículos.
struct CompanyAccount {
    company_id: CompanyId,
    vehicles: Vec<VehicleAccount>,
    credit_limit: f64,
}

/// Estado de un commit en curso (para 2PC).
struct CommitState {
    id: u64,
    participants: Vec<HubId>,
    votes: std::collections::HashMap<HubId, bool>,
    prepared: bool,
}

/// Cuenta de un vehículo individual.
struct VehicleAccount {
    vehicle_id: VehicleId,
    current_balance: f64,
    limit: f64,
}

