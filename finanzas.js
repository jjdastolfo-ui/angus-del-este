// ─────────────────────────────────────────────────────────────────────────────
// FINANZAS — el enlace con IMPROLUX (o VIDELA), el sistema financiero.
//
// Tres flujos:
//   1. El financiero le pide a RODEO el stock por categoría para valuar el
//      patrimonio: GET /api/rodeo-resumen. Sale con la cantidad en plantel, la
//      cantidad marcada para venta y los kilos promedio reales de cada categoría.
//   2. Cuando en RODEO se registra una venta (salida con precio), se le manda
//      la transacción al financiero. Hay dos generaciones: los nuevos (VIDELA)
//      reciben POST /api/transacciones; los viejos (IMPROLUX) sólo tienen
//      POST /api/ejecutar-accion, y ahí el cuerpo va anidado dentro de "accion".
//      Ver enviarTransaccion: se intenta la nueva y se cae a la vieja sola.
//   3. El bot de RODEO puede leer el financiero (resumen, transacciones, stock
//      valuado) para contestar preguntas de plata.
//
// Variables: FINANZAS_URL (la dirección del financiero) · FINANZAS_CAMPO (cómo
// se llama este campo allá, ej. "AMAKAIK") · FINANZAS_CLAVE (opcional, se
// manda como header X-Clave si el financiero la pide).
// Todo lo que se manda o se recibe queda anotado en la tabla `enlaces`.
// ─────────────────────────────────────────────────────────────────────────────

let _fetch = (...a) => globalThis.fetch(...a);
const setFetch = f => { _fetch = f; };   // para las pruebas

function init(db) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS enlaces (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      direccion TEXT NOT NULL,      -- 'enviado' | 'recibido' | 'consulta'
      que TEXT NOT NULL,            -- 'venta' | 'stock' | 'resumen' | ...
      detalle TEXT,
      ok INTEGER DEFAULT 1,
      respuesta TEXT,
      created_at TEXT DEFAULT (datetime('now')));
  `);
}

// La configuración del financiero: la de la empresa si viene, si no la global.
const config = fin => fin && (fin.url || fin.campo || fin.clave) ? { url: String(fin.url || "").replace(/\/$/, ""), campo: fin.campo || null, clave: fin.clave || null } : ({
  url: String(process.env.FINANZAS_URL || "").replace(/\/$/, ""),
  campo: process.env.FINANZAS_CAMPO || null,
  clave: process.env.FINANZAS_CLAVE || null
});
const configurado = fin => !!config(fin).url;

// Si otra empresa apunta al mismo financiero, escribir ahí le mete la plata de
// una en los libros de la otra. Mejor no cargar nada y decirlo.
const compartido = fin => (fin && Array.isArray(fin.compartido_con) && fin.compartido_con.length) ? fin.compartido_con : null;
const motivoCompartido = fin => `Este financiero es el mismo que usa ${compartido(fin).join(" y ")}: cargar acá le mete la plata de una empresa en los libros de la otra. No lo mando. Hay que darle a esta empresa su propio sistema (FINANZAS_URL propia en EMPRESAS), o dejarla sin enlazar.`;

function anotar(db, direccion, que, detalle, ok, respuesta) {
  try { db.prepare("INSERT INTO enlaces (direccion, que, detalle, ok, respuesta) VALUES (?,?,?,?,?)").run(direccion, que, detalle || null, ok ? 1 : 0, typeof respuesta === "string" ? respuesta.slice(0, 2000) : JSON.stringify(respuesta || null).slice(0, 2000)); } catch (e) {}
}

async function llamar(ruta, opciones = {}, fin) {
  const c = config(fin);
  if (!c.url) throw new Error("No está configurado FINANZAS_URL: el sistema financiero no está enlazado.");
  const headers = { "Content-Type": "application/json", ...(c.clave ? { "X-Clave": c.clave } : {}), ...(opciones.headers || {}) };
  // El financiero multiempresa lee ?empresa= y ?campo= (es lo que le inyecta el portal RODEO).
  let url = c.url + ruta;
  if (c.campo) { const u = new URL(url); if (!u.searchParams.has("empresa")) u.searchParams.set("empresa", c.campo); if (!u.searchParams.has("campo")) u.searchParams.set("campo", c.campo); url = u.toString(); }
  const r = await _fetch(url, { ...opciones, headers, signal: AbortSignal.timeout(opciones.timeout || 15000) });
  const texto = await r.text();
  let datos; try { datos = JSON.parse(texto); } catch (e) { datos = texto; }
  if (!r.ok) throw new Error(`El financiero respondió ${r.status}${datos && datos.error ? ": " + datos.error : ""}`);
  return datos;
}

// ── 1. EL STOCK, COMO LO LEE EL FINANCIERO ───────────────────────────────────
// Cada fila: categoría × registro (PP o GENERAL), cuántos quedan en el plantel,
// cuántos están marcados para venta, y los kilos promedio de las últimas pesadas.

function resumenRodeo(db, { campoKey, campoNombre, destinosMod } = {}) {
  const hoy = new Date().toISOString().slice(0, 10);
  const filas = db.prepare(`
    SELECT a.rp, upper(COALESCE(a.categoria,'SIN CATEGORIA')) categoria, upper(COALESCE(a.registro,'')) registro, a.sexo, a.fecha_nac,
      (SELECT peso FROM pesadas p WHERE p.animal_id=a.id ORDER BY p.fecha DESC, p.id DESC LIMIT 1) peso,
      (SELECT fecha FROM pesadas p WHERE p.animal_id=a.id ORDER BY p.fecha DESC, p.id DESC LIMIT 1) fecha_peso
    FROM animales a WHERE upper(COALESCE(a.estado,'ACTIVO'))='ACTIVO'`).all();
  let salen = new Set();
  try { salen = (destinosMod || require("./destinos.js")).destinadosASalir(db); } catch (e) {}

  const grupos = new Map();
  for (const f of filas) {
    const registro = /^PP$|PURO|PEDIGREE/.test(f.registro) ? "PP" : f.registro === "PC" ? "PC" : "GENERAL";
    const k = `${f.categoria}|${registro}`;
    if (!grupos.has(k)) grupos.set(k, { categoria: f.categoria, registro, plantel: 0, venta: 0, pesos: [], sin_peso: 0 });
    const g = grupos.get(k);
    if (salen.has(String(f.rp).toUpperCase())) g.venta++; else g.plantel++;
    // Una pesada de hace más de un año no dice el peso de hoy.
    if (f.peso && f.fecha_peso && (new Date(hoy) - new Date(f.fecha_peso)) / 86400000 <= 365) g.pesos.push(f.peso); else g.sin_peso++;
  }
  const orden = ["VACA", "VAQUILLONA", "TORO", "TORITO", "NOVILLO", "TERNERO", "TERNERA"];
  const categorias = [...grupos.values()].map(g => {
    const kg = g.pesos.length ? Math.round(g.pesos.reduce((a, b) => a + b, 0) / g.pesos.length) : null;
    return { categoria: g.categoria, registro: g.registro, plantel: g.plantel, venta: g.venta, cantidad: g.plantel + g.venta,
      kg_estimado: kg, kg_prom: kg, con_peso: g.pesos.length, sin_peso: g.sin_peso, kg_total: kg ? kg * (g.plantel + g.venta) : null };
  }).sort((a, b) => (orden.indexOf(a.categoria) + 1 || 99) - (orden.indexOf(b.categoria) + 1 || 99) || a.registro.localeCompare(b.registro));
  const total = categorias.reduce((s, c) => s + c.cantidad, 0);
  return { campo: campoKey || null, nombre: campoNombre || null, generado: new Date().toISOString(), fuente: "rodeo",
    categorias, rodeo: categorias,   // 'rodeo' por compatibilidad con la lectura vieja
    totales: { cabezas: total, plantel: categorias.reduce((s, c) => s + c.plantel, 0), venta: categorias.reduce((s, c) => s + c.venta, 0),
      kg_total: categorias.reduce((s, c) => s + (c.kg_total || 0), 0) } };
}

// Cargar una transacción. Hay dos generaciones de financiero:
//
//   nuevo   POST /api/transacciones con la transacción en el cuerpo (VIDELA).
//   viejo   POST /api/ejecutar-accion, y el cuerpo va ANIDADO dentro de "accion"
//           (IMPROLUX). Allá la ruta hace `req.body.accion` y después le pide
//           `.accion` a eso, así que mandarlo plano —{accion:"registrar_..."}—
//           devuelve 400 "Falta la acción" y el gasto se pierde en silencio.
//
// Se intenta la primera y, si no está o no la entiende, la otra.
async function enviarTransaccion(cuerpo, fin) {
  try { return await llamar("/api/transacciones", { method: "POST", body: JSON.stringify(cuerpo) }, fin); }
  catch (e) {
    // 404: la ruta no existe. 400 "falta la acción": existe otra que espera acciones.
    if (!/respondió 404/.test(e.message) && !/respondió 40\d[^]*acci[oó]n/i.test(e.message)) throw e;
    const r = await llamar("/api/ejecutar-accion", { method: "POST", body: JSON.stringify({
      accion: {
        accion: "registrar_transaccion", fecha: cuerpo.fecha, concepto: cuerpo.concepto, detalle: cuerpo.detalle,
        ingreso: cuerpo.ingreso || 0, egreso: cuerpo.egreso || 0, proveedor: cuerpo.proveedor || ""
      } }) }, fin);
    // Contesta en texto con emojis: si empieza con ❌, no cargó nada.
    if (r && typeof r.respuesta === "string" && /❌|no pude|faltan? /i.test(r.respuesta)) throw new Error(r.respuesta.replace(/[❌📝📤📥📁🏪✅💰📊💡⚠️]/g, "").trim());
    return { ...r, via: "ejecutar-accion" };
  }
}

// ── 2. LAS VENTAS VAN AL FINANCIERO ──────────────────────────────────────────
/**
 * Una venta: uno o varios animales que salieron el mismo día al mismo comprador.
 * `precio` es el total en la moneda del financiero; `precio_por_cabeza` si viene
 * así; `kg` los kilos vendidos si se pesaron.
 */
async function enviarVenta(db, venta, fin) {
  const { rps = [], fecha, comprador, detalle } = venta;
  const total = venta.precio_total != null ? Number(venta.precio_total)
    : venta.precio_por_cabeza != null ? Number(venta.precio_por_cabeza) * rps.length
    : venta.precio != null ? Number(venta.precio) : 0;
  const cats = db.prepare(`SELECT categoria, COUNT(*) n FROM animales WHERE upper(rp) IN (${rps.map(() => "?").join(",") || "''"}) GROUP BY categoria`).all(...rps.map(r => String(r).toUpperCase()));
  const queSeVende = cats.map(c => `${c.n} ${String(c.categoria || "animal").toLowerCase()}${c.n === 1 ? "" : c.categoria && /A$/.test(c.categoria) ? "s" : "s"}`).join(", ");
  const texto = detalle || `Venta ${queSeVende} (RP ${rps.join(", ")})${venta.kg ? ` · ${venta.kg} kg` : ""}${comprador ? ` · ${comprador}` : ""} · desde RODEO`;
  if (!configurado(fin)) { anotar(db, "enviado", "venta", texto, false, "sin FINANZAS_URL"); return { ok: false, enviado: false, motivo: "El financiero no está enlazado (FINANZAS_URL o EMPRESAS)", detalle: texto }; }
  if (compartido(fin)) { anotar(db, "enviado", "venta", texto, false, "financiero compartido con otra empresa"); return { ok: false, enviado: false, motivo: motivoCompartido(fin), detalle: texto }; }
  if (!(total > 0)) { anotar(db, "enviado", "venta", texto, false, "sin precio"); return { ok: false, enviado: false, motivo: "Sin precio: no se manda al financiero", detalle: texto }; }
  const cuerpo = { fecha: fecha || new Date().toISOString().slice(0, 10), concepto: venta.concepto || "VENTA HACIENDA", detalle: texto,
    ingreso: total, proveedor: comprador || "", fuente: "rodeo", campo: config(fin).campo || undefined };
  try {
    const r = await enviarTransaccion(cuerpo, fin);
    anotar(db, "enviado", "venta", texto, true, r);
    return { ok: true, enviado: true, id_financiero: r && r.id, monto: total, detalle: texto };
  } catch (e) {
    anotar(db, "enviado", "venta", texto, false, e.message);
    return { ok: false, enviado: false, motivo: e.message, detalle: texto };
  }
}

// ── 2b. UN GASTO O UN INGRESO CUALQUIERA ─────────────────────────────────────
/**
 * Registra un movimiento en el financiero: un gasto del campo (sanidad, alimento,
 * combustible, personal) o un ingreso que no sea venta de hacienda. Con
 * simular=true sólo devuelve lo que mandaría, sin escribir.
 */
async function registrarMovimiento(db, m, fin) {
  const concepto = String(m.concepto || "").toUpperCase().trim();
  if (!concepto) throw new Error("Falta el concepto (SANIDAD, ALIMENTO, COMBUSTIBLE…)");
  const egreso = Number(m.egreso || 0), ingreso = Number(m.ingreso || 0);
  if (!(egreso > 0) && !(ingreso > 0)) throw new Error("Falta el monto: egreso (gasto) o ingreso");
  const cuerpo = { fecha: m.fecha || new Date().toISOString().slice(0, 10), concepto,
    detalle: (m.detalle || "") + (m.detalle ? " · " : "") + "desde RODEO", ingreso, egreso,
    proveedor: m.proveedor || "", es_cc: m.es_cc ? 1 : 0, fuente: "rodeo", campo: config(fin).campo || undefined };
  if (m.simular) return { simulado: true, enviado: false, movimiento: cuerpo, mensaje: `Listo para registrar: ${concepto} ${egreso > 0 ? "gasto" : "ingreso"} ${egreso || ingreso}${m.proveedor ? " · " + m.proveedor : ""}. Confirmá y lo mando.` };
  if (!configurado(fin)) { anotar(db, "enviado", "movimiento", cuerpo.detalle, false, "sin financiero"); return { ok: false, enviado: false, motivo: "El financiero no está enlazado para esta empresa" }; }
  if (compartido(fin)) { anotar(db, "enviado", "movimiento", `${concepto} ${egreso || ingreso}`, false, "financiero compartido con otra empresa"); return { ok: false, enviado: false, motivo: motivoCompartido(fin), movimiento: cuerpo }; }
  try {
    const r = await enviarTransaccion(cuerpo, fin);
    anotar(db, "enviado", "movimiento", `${concepto} ${egreso || ingreso}`, true, r);
    return { ok: true, enviado: true, id_financiero: r && r.id, movimiento: cuerpo, mensaje: `Registrado en el financiero: ${concepto} ${egreso > 0 ? "-" : "+"}${egreso || ingreso}${m.proveedor ? " · " + m.proveedor : ""}` };
  } catch (e) {
    anotar(db, "enviado", "movimiento", `${concepto} ${egreso || ingreso}`, false, e.message);
    return { ok: false, enviado: false, motivo: e.message, movimiento: cuerpo };
  }
}

// ── 2c. CUALQUIER OTRA COSA DEL FINANCIERO ───────────────────────────────────
//
// Antes había una función por cosa: enviarVenta, registrarMovimiento. Eso deja
// afuera todo lo demás que el financiero sabe hacer — cheques, cuentas
// corrientes, inversores, presupuestos, laboreos — y obliga a escribir una
// función nueva cada vez. El financiero ya tiene UNA puerta que ejecuta
// cualquiera de sus acciones: POST /api/ejecutar-accion. Esto es esa puerta.
//
// El bot de RODEO arma la acción y la manda; no hay una lista de funciones que
// mantener acá al día.

/** Lo que el financiero sabe hacer. Se le pregunta a él; si no sabe contestar,
 *  se usa el catálogo de abajo. Se guarda en memoria para no preguntar siempre. */
const _catalogos = new Map();
async function acciones(fin) {
  const url = config(fin).url;
  if (!url) return ACCIONES_FINANCIERO;
  if (_catalogos.has(url)) return _catalogos.get(url);
  let cat = ACCIONES_FINANCIERO;
  try {
    const r = await llamar("/api/acciones", { timeout: 8000 }, fin);
    const texto = typeof r === "string" ? r : (r && (r.acciones || r.catalogo));
    if (texto && String(texto).length > 50) cat = String(texto);
  } catch (e) { /* financiero viejo: queda el catálogo local */ }
  _catalogos.set(url, cat);
  return cat;
}

/**
 * Ejecuta en el financiero cualquier acción de su repertorio.
 * `accion` es el objeto tal cual lo espera allá: { accion: "...", ...campos }.
 * Con simular=true devuelve lo que mandaría sin escribir nada.
 */
async function ejecutar(db, accion, fin, opciones = {}) {
  const nombre = accion && accion.accion ? String(accion.accion) : null;
  if (!nombre) return { ok: false, motivo: "Falta el nombre de la acción (el campo 'accion')." };

  // Las lecturas no escriben nada, así que no las frena ninguna guarda.
  const soloLee = /^(ver_|resumen|informe|buscar_)/.test(nombre);
  const resumido = `${nombre}${accion.monto ? " " + accion.monto : ""}${accion.proveedor ? " · " + accion.proveedor : ""}`;

  if (opciones.simular) return { simulado: true, enviado: false, accion, mensaje: `Listo para mandar al financiero: ${resumido}. Confirmá y lo ejecuto.` };
  if (!configurado(fin)) { anotar(db, "enviado", nombre, resumido, false, "sin financiero"); return { ok: false, enviado: false, motivo: "El financiero no está enlazado para esta empresa" }; }
  // La plata de una empresa no entra en los libros de la otra.
  if (!soloLee && compartido(fin)) { anotar(db, "enviado", nombre, resumido, false, "financiero compartido"); return { ok: false, enviado: false, motivo: motivoCompartido(fin), accion }; }

  try {
    const r = await llamar("/api/ejecutar-accion", { method: "POST", body: JSON.stringify({ accion }) }, fin);
    // Contesta en texto con emojis. Si empieza con ❌ no hizo nada, aunque el HTTP sea 200.
    const texto = r && typeof r.respuesta === "string" ? r.respuesta : (typeof r === "string" ? r : null);
    if (texto && /^\s*❌/.test(texto)) {
      anotar(db, "enviado", nombre, resumido, false, texto);
      return { ok: false, enviado: false, motivo: texto.replace(/^\s*❌\s*/, ""), accion };
    }
    anotar(db, "enviado", nombre, resumido, true, r);
    return { ok: true, enviado: true, respuesta: texto || r, accion };
  } catch (e) {
    anotar(db, "enviado", nombre, resumido, false, e.message);
    return { ok: false, enviado: false, motivo: e.message, accion };
  }
}

/**
 * Lee la base del financiero con SQL, como lo hace su propio bot.
 * Sin sql devuelve el esquema y las categorías: eso es lo primero que hay que
 * pedir, porque cada financiero tiene tablas distintas (VIDELA lleva kg de
 * carne en columnas aparte, IMPROLUX no).
 */
async function consultarSQL(db, { sql } = {}, fin) {
  if (!configurado(fin)) return { ok: false, motivo: "El financiero no está enlazado para esta empresa" };
  try {
    const r = await llamar("/api/consultar", { method: "POST", body: JSON.stringify(sql ? { sql } : {}) }, fin);
    if (!sql) { anotar(db, "consulta", "esquema", null, true, `${JSON.stringify(r).length} bytes`); return { ok: true, ...r }; }
    anotar(db, "consulta", "sql", String(sql).slice(0, 300), true, `${(r && r.filas ? r.filas.length : 0)} filas`);
    return { ok: true, ...r };
  } catch (e) {
    // Un financiero viejo no tiene la ruta: hay que actualizarlo.
    if (/respondió 404/.test(e.message)) {
      anotar(db, "consulta", "sql", String(sql || "").slice(0, 300), false, "sin /api/consultar");
      return { ok: false, motivo: "Este financiero todavía no tiene la lectura abierta (/api/consultar): hay que actualizarle el server. Mientras tanto, usá la herramienta finanzas con sus consultas fijas." };
    }
    anotar(db, "consulta", "sql", String(sql || "").slice(0, 300), false, e.message);
    return { ok: false, motivo: e.message };
  }
}

// El catálogo de reserva, para un financiero que todavía no tenga /api/acciones.
// La versión que manda es la que devuelve el financiero.
const ACCIONES_FINANCIERO = `Acciones del sistema financiero. Se mandan con la herramienta del financiero, un objeto por acción.

MOVIMIENTOS
{"accion":"registrar_transaccion","fecha":"YYYY-MM-DD","concepto":"CATEGORIA","detalle":"","ingreso":0,"egreso":0,"proveedor":""}
{"accion":"editar_transaccion","id":0,"concepto":"","detalle":"","ingreso":0,"egreso":0}
{"accion":"borrar_transaccion","id":0}   // anular_transaccion hace lo mismo
{"accion":"ver_ultimos"} · {"accion":"ver_por_fecha","fecha":"YYYY-MM-DD"} · {"accion":"resumen_mes"} · {"accion":"resumen_periodo","desde":"","hasta":""}

CUENTAS CORRIENTES — los pagos a proveedor NO afectan el flujo de caja; viven en cc_movimientos, no en transacciones.
{"accion":"nuevo_proveedor","proveedor":"","notas":""}
{"accion":"pago_proveedor","proveedor":"","monto":0,"fecha":"YYYY-MM-DD","medio":"EFECTIVO/TRANSFERENCIA/CHEQUE","notas":""}
{"accion":"ver_cuentas"}
{"accion":"editar_pago_cc","id":0,"monto":0,"fecha":"YYYY-MM-DD","proveedor":"","medio":"","notas":""}
{"accion":"borrar_pago_cc","id":0}
{"accion":"editar_proveedor","proveedor":"nombre actual","nombre":"nombre nuevo"}
{"accion":"borrar_proveedor","proveedor":"nombre"}
// Un pago a proveedor NO toca el flujo: el gasto entró con la compra, el pago solo cancela deuda.
// Por eso corregirlo o deshacerlo mueve el saldo del proveedor y nada más.
// El id de cada pago lo muestra ver_cc_detalle. borrar_proveedor solo anda si no tiene movimientos. · {"accion":"ver_cc_detalle","proveedor":""}

CHEQUES DE TERCEROS — un cheque es un instrumento de cobro que circula; en cartera no mueve el flujo.
{"accion":"recibir_cheque","monto":0,"recibido_de":"","numero":"","fecha_cobro":"YYYY-MM-DD","es_electronico":true,"kg_carne":0,"concepto_cobro":"VENTA GANADO"}
{"accion":"cobrar_cheque","cheque":"id o número","fecha":"YYYY-MM-DD"}
{"accion":"endosar_cheque","cheque":"id o número","entregado_a":"","concepto_pago":""}
{"accion":"rechazar_cheque","cheque":"id o número","motivo":""}   // rebotó de verdad, en el banco
{"accion":"deshacer_cheque","cheque":"id o número"}   // ME EQUIVOQUÉ: vuelve a cartera y da de baja todo lo que generó
{"accion":"editar_cheque","cheque":"id o número","monto":0,"numero":"","recibido_de":"","fecha_cobro":"","banco":"","kg_carne":0}   // sólo los campos que cambian; si ya se movió, deshacer primero
{"accion":"borrar_cheque","cheque":"id o número","forzar":true}   // no existía; si ya se movió pide confirmar
{"accion":"ver_cartera"} · {"accion":"buscar_cheque","texto":""}
// Endosar es cobrarlo y pagarlo en el mismo acto: registra las dos patas y la caja no se mueve.
// Si se cargó o se movió mal, deshacer_cheque lo vuelve a cartera. rechazar_cheque es sólo para un rebote real.
{"accion":"nuevo_cheque","fecha_emision":"","fecha_cobro":"","tipo":"EMITIDO","proveedor":"","monto":0,"banco":"","concepto":""}  // cheques PROPIOS que emitimos
{"accion":"marcar_cheque_cobrado","id":0} · {"accion":"ver_cheques"}

EVENTOS DEL CAMPO — lluvias, heladas, trabajos, visitas, problemas. Van al diario del campo.
{"accion":"anotar_evento","texto":"lo que pasó","tipo":"LLUVIA|HELADA|GRANIZO|VIENTO|SECA|TRABAJO|PASTURA|SANIDAD|VISITA|PROBLEMA","mm":0,"fecha":"YYYY-MM-DD","lugar":""}
{"accion":"ver_eventos"}
// El tipo y los milímetros se deducen del texto. La lluvia se acumula y la respuesta dice cuánto va en el mes.

INVERSORES — el capital entra como ingreso de caja; las devoluciones salen de caja.
El interés corre sobre el saldo pendiente, no sobre el capital original: cada devolución
cancela primero el interés corrido y después capital.
{"accion":"nuevo_inversor","inversor":"","capital":0,"tasa":0.08,"notas":""}
{"accion":"pago_parcial_inversor","inversor":"","monto":0,"fecha":"YYYY-MM-DD","notas":""}
{"accion":"pago_inversor","inversor":"","fecha":"YYYY-MM-DD"}   // devolucion_inversor hace lo mismo
{"accion":"ver_inversores"}
{"accion":"ver_inversor","inversor":""}
{"accion":"editar_inversor","id":0,"fecha":"YYYY-MM-DD","capital":0,"tasa":0.08,"nombre":"","notas":""}
{"accion":"borrar_inversor","id":0}
{"accion":"deshacer_pago_inversor","id":0}
// pago_parcial deja al inversor ABIERTO; pago_inversor cancela lo que falte y lo cierra.
// editar_inversor manda solo los campos que cambian y arrastra el ingreso de caja del alta:
// la fecha es lo que más se corrige, porque los intereses se cuentan desde ahí.
// borrar_inversor es para un alta equivocada — borra también sus movimientos de caja.
// Los números de inversor y de pago salen de ver_inversores y ver_inversor.

DIVIDENDOS — retiro de socios: mueve la caja pero NO es gasto del ejercicio.
{"accion":"registrar_dividendo","socio":"","monto":0,"fecha":"YYYY-MM-DD","notas":""}
{"accion":"ver_dividendos"}

PRESUPUESTOS E INFORMES
{"accion":"set_presupuesto","ciclo":"","concepto":"","monto_anual":0} · {"accion":"ver_presupuestos"}
{"accion":"informe_ciclo","ciclo":""} · {"accion":"informe_mensual"}
{"accion":"informe_pdf","ciclo":""} · {"accion":"informe_mensual_pdf","mes":"YYYY-MM"}   // devuelven un PDF

INSUMOS Y STOCK
{"accion":"compra_insumo","fecha":"","producto":"","rubro":"VETERINARIO/AGRICOLA/ALIMENTO","categoria":"","envases":0,"contenido_envase":0,"unidad":"ml/kg/unidad","precio_envase":0,"proveedor":""}
// Genera el egreso Y la entrada de stock de una vez. Si faltan los envases, el contenido por envase o el precio, preguntá antes de mandarla: no inventes cantidades.

LABOREOS
{"accion":"nuevo_laboreo","lote":"","titulo":"","ciclo":"","hectareas":0} · {"accion":"agregar_item_laboreo","orden":0,"descripcion":"","cantidad":0,"precio_unitario":0}
{"accion":"ejecutar_laboreo","orden":0} · {"accion":"ver_laboreos"} · {"accion":"ver_laboreo","orden":0}`;

// ── 3. LEER EL FINANCIERO ────────────────────────────────────────────────────
/**
 * consulta: "resumen" (el mes en curso), "transacciones" (con desde/hasta/concepto/texto),
 * "ganado" (el stock valuado que tiene el financiero), "cuentas", "cheques".
 */
async function consultar(db, { consulta = "resumen", desde, hasta, concepto, texto, limite = 200 } = {}, fin) {
  const c = String(consulta).toLowerCase();
  let datos;
  if (c === "transacciones") {
    const todas = await llamar(`/api/transacciones?limite=3000`, {}, fin);
    let lista = Array.isArray(todas) ? todas : (todas.transacciones || []);
    if (desde) lista = lista.filter(t => String(t.fecha) >= desde);
    if (hasta) lista = lista.filter(t => String(t.fecha) <= hasta);
    if (concepto) lista = lista.filter(t => String(t.concepto || "").toUpperCase().includes(String(concepto).toUpperCase()));
    if (texto) lista = lista.filter(t => `${t.detalle || ""} ${t.proveedor || ""}`.toUpperCase().includes(String(texto).toUpperCase()));
    const porConcepto = {};
    for (const t of lista) { const k = t.concepto || "?"; porConcepto[k] = porConcepto[k] || { ingresos: 0, egresos: 0, n: 0 }; porConcepto[k].ingresos += Number(t.ingreso) || 0; porConcepto[k].egresos += Number(t.egreso) || 0; porConcepto[k].n++; }
    datos = { total: lista.length, ingresos: lista.reduce((s, t) => s + (Number(t.ingreso) || 0), 0), egresos: lista.reduce((s, t) => s + (Number(t.egreso) || 0), 0),
      por_concepto: porConcepto, transacciones: lista.slice(0, limite).map(t => ({ fecha: t.fecha, concepto: t.concepto, detalle: t.detalle, ingreso: t.ingreso, egreso: t.egreso, proveedor: t.proveedor })) };
  } else if (c === "ganado") datos = await llamar("/api/ganado", {}, fin);
  else if (c === "cuentas") datos = await llamar("/api/cuentas", {}, fin);
  else if (c === "cheques") datos = await llamar("/api/cheques", {}, fin);
  else datos = await llamar("/api/resumen", {}, fin);
  anotar(db, "consulta", c, JSON.stringify({ desde, hasta, concepto, texto }), true, `${JSON.stringify(datos).length} bytes`);
  return datos;
}

// ── ESTADO Y PRUEBA ──────────────────────────────────────────────────────────

async function estado(db, fin) {
  const c = config(fin);
  const ultimos = (() => { try { return db.prepare("SELECT direccion, que, detalle, ok, respuesta, created_at FROM enlaces ORDER BY id DESC LIMIT 20").all(); } catch (e) { return []; } })();
  const out = { configurado: !!c.url, url: c.url || null, campo: c.campo, con_clave: !!c.clave,
    compartido_con: compartido(fin), aviso: compartido(fin) ? motivoCompartido(fin) : null, ultimos };
  if (c.url) {
    try { const r = await llamar("/api/resumen", { timeout: 8000 }, fin); out.conecta = true; out.resumen = r; }
    catch (e) { out.conecta = false; out.error = e.message; }
  }
  return out;
}

// Le pide al financiero que venga a buscar el stock (él llama a /api/rodeo-resumen).
async function pedirSincronizacion(db, campoKey, fin, todosLosCampos) {
  const campos = Array.isArray(todosLosCampos) && todosLosCampos.length ? todosLosCampos : [campoKey];
  const r = await llamar("/api/ganado/sync-ade", { method: "POST", body: JSON.stringify({ campo_ade: campoKey, campos_ade: campos, campo: config(fin).campo || undefined }) }, fin);
  anotar(db, "recibido", "stock", `sync pedido para ${campoKey}`, true, r);
  return r;
}

module.exports = { init, config, configurado, resumenRodeo, enviarVenta, registrarMovimiento, enviarTransaccion, consultar, estado, pedirSincronizacion, setFetch, llamar, ejecutar, acciones, consultarSQL, ACCIONES_FINANCIERO };
