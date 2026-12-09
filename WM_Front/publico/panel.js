// #######################################################################
// Panel de control: pide los datos a API_Central (a través del servidor del Front) y los pinta
// #######################################################################
// Cada navegador hace sus propias peticiones: se puede abrir en tantas pestañas o pantallas como se quiera.
const INTERVALO_MS = 2000;
const ULTIMOS_EVENTOS = 40;

const NOMBRES_ESTADO = {
    DESCONECTADA: "Desconectada", DISPONIBLE: "Disponible", SOLICITADA: "Solicitada",
    REGANDO: "Regando", FUGA: "Fuga", PARADA: "Fuera de servicio", SIN_AUTENTICAR: "Sin autenticar",
};

// ---------- Utilidades ----------
// Todo lo que viene de la API se escapa antes de meterlo en el HTML: un nombre de operario o una descripción de la
// auditoría con "<script>" se vería como texto, no se ejecutaría (evita XSS)
function esc(valor) {
    return String(valor ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}
function hora(iso) {
    if (!iso) return "–";
    const fecha = new Date(iso);
    return isNaN(fecha) ? esc(iso) : fecha.toLocaleTimeString("es-ES");
}
function litros(volumen) {
    const n = Number(volumen);
    return volumen == null || isNaN(n) ? "–" : `${n.toFixed(1)} L`;
}
function $(id) { return document.getElementById(id); }

async function pedir(ruta) {
    const respuesta = await fetch(`/api${ruta}`, { cache: "no-store" });
    if (!respuesta.ok) {
        // 502: el servidor del Front no llega a API_Central. Cualquier otro: error de API_Central (por ejemplo, su BD)
        const cuerpo = await respuesta.json().catch(() => ({}));
        throw new Error(cuerpo.error || `API_Central respondió ${respuesta.status}`);
    }
    return respuesta.json();
}

// ---------- Avisos: los mensajes de error que pide la guía ----------
function calcularAvisos(estaciones, clima) {
    const avisos = [];
    const climaDe = Object.fromEntries(clima.map(c => [c.id_estacion, c]));
    for (const e of estaciones) {
        if (e.incidencia) {
            avisos.push(["error", `Imposible conectar con ${e.id}. Mensajes no comprensibles.`]);
        }
        if (e.estado === "FUGA") {
            avisos.push(["error", `${e.id}: fuga detectada. Estación fuera de servicio hasta que se repare.`]);
        } else if (e.estado === "PARADA") {
            let motivo = "";
            if (e.clave === "REVOCADA") motivo = " (clave revocada: debe autenticarse de nuevo)";
            else if (e.alerta_clima) motivo = " (alerta de clima)";
            avisos.push(["alerta", `${e.id} no disponible. WS fuera de servicio${motivo}.`]);
        } else if (e.estado === "DESCONECTADA") {
            avisos.push(["alerta", `${e.id} no disponible: sin conexión con WM_Central.`]);
        }
        if (e.token === "CADUCADO") {
            avisos.push(["alerta", `${e.id}: token caducado. Debe renovarlo en WM_Registry para volver a autenticarse.`]);
        }
    }
    for (const c of clima) {
        if (!c.disponible && c.mensaje) {
            avisos.push(["error", `Clima de ${c.id_estacion} (${c.ciudad}): ${c.mensaje}`]);
        }
        if (c.alerta) {
            const temp = c.temperatura != null ? `${Number(c.temperatura).toFixed(1)} °C` : "";
            avisos.push(["alerta", `Alerta de clima en ${c.id_estacion} (${c.ciudad}): ${temp} ${c.condicion ?? ""}. No se puede regar.`]);
        }
    }
    return avisos;
}

function pintarAvisos(avisos, errorAPI) {
    const lista = errorAPI ? [["error", `${errorAPI}. Mostrando los últimos datos conocidos; se reintenta cada 2 s.`], ...avisos] : avisos;
    $("avisos").innerHTML = lista.map(([tipo, texto]) =>
        `<div class="aviso aviso-${tipo}"><span class="aviso-icono">${tipo === "error" ? "✖" : "⚠"}</span><span>${esc(texto)}</span></div>`
    ).join("");
}

// ---------- Secciones ----------
function pintarResumen(estaciones, clima) {
    $("n-conectadas").textContent = estaciones.filter(e => e.estado && e.estado !== "DESCONECTADA").length + " / " + estaciones.length;
    $("n-regando").textContent = estaciones.filter(e => e.estado === "REGANDO").length;
    $("n-alertas").textContent = clima.filter(c => c.alerta).length;
    $("n-incidencias").textContent = estaciones.filter(e => e.incidencia || e.estado === "FUGA").length;
}

function marca(valor, buenos, malos) {
    const clase = buenos.includes(valor) ? "marca-ok" : malos.includes(valor) ? "marca-mal" : "marca-aviso";
    return `<span class="${clase}">${esc(valor)}</span>`;
}

function pintarEstaciones(estaciones) {
    if (!estaciones.length) {
        $("estaciones").innerHTML = `<p class="vacio">No hay estaciones dadas de alta.</p>`;
        return;
    }
    $("estaciones").innerHTML = estaciones.map(e => {
        // estado null: dada de alta en el Registry pero todavía no se ha autenticado en Central
        const estado = e.estado || "SIN_AUTENTICAR";
        const riego = estado === "REGANDO"
            ? `<dt>Riego</dt><dd>${esc(e.caudal ?? "–")} L/min · ${litros(e.volumen)}</dd>` : "";
        return `
        <article class="tarjeta e-${esc(estado)}">
            <div class="tarjeta-cabecera">
                <span class="tarjeta-id">${esc(e.id)}</span>
                <span class="estado">${esc(NOMBRES_ESTADO[estado] || estado)}</span>
            </div>
            <div class="tarjeta-ubicacion">📍 ${esc(e.ubicacion || "Sin ubicación")}</div>
            <dl class="datos">
                <dt>Registro</dt><dd>${e.registrada ? '<span class="marca-ok">Registrada</span>' : '<span class="marca-mal">No registrada</span>'}</dd>
                <dt>Token</dt><dd>${marca(e.token, ["VIGENTE"], ["CADUCADO"])}</dd>
                <dt>Clave</dt><dd>${marca(e.clave, ["ACTIVA"], ["REVOCADA"])}${e.incidencia ? ' <span class="marca-mal">· no coincide</span>' : ""}</dd>
                <dt>Clima</dt><dd>${e.alerta_clima ? '<span class="marca-aviso">Alerta</span>' : '<span class="marca-ok">Favorable</span>'}</dd>
                <dt>Operario</dt><dd>${esc(e.operario || "–")}</dd>
                ${riego}
            </dl>
        </article>`;
    }).join("");
}

function pintarRiegos(riegos) {
    $("riegos").innerHTML = riegos.length
        ? riegos.map(r => `<tr><td>${esc(r.id_estacion)}</td><td>${esc(r.operario || "–")}</td>
                           <td>${hora(r.inicio)}</td><td class="num">${litros(r.volumen)}</td></tr>`).join("")
        : `<tr><td colspan="4" class="vacio">No hay riegos en curso.</td></tr>`;
}

function pintarClima(clima) {
    $("clima").innerHTML = clima.length
        ? clima.map(c => {
            const estado = !c.disponible
                ? '<span class="marca-mal">Sin datos</span>'
                : c.alerta ? `<span class="marca-aviso">Alerta · ${esc(c.condicion)}</span>` : `<span class="marca-ok">${esc(c.condicion)}</span>`;
            const temp = c.temperatura != null ? `${Number(c.temperatura).toFixed(1)} °C` : "–";
            return `<tr><td>${esc(c.id_estacion)}</td><td>${esc(c.ciudad)}</td><td class="num">${temp}</td>
                    <td>${estado}</td><td>${hora(c.actualizado)}</td></tr>`;
        }).join("")
        : `<tr><td colspan="5" class="vacio">WM_W todavía no ha enviado datos.</td></tr>`;
}

function pintarOperarios(operarios) {
    $("operarios").innerHTML = operarios.length
        ? operarios.map(o => `<li><span class="op-id">${esc(o.id)}</span>${esc(o.nombre)}</li>`).join("")
        : `<li class="vacio">No hay operarios dados de alta.</li>`;
}

function pintarEventos(eventos) {
    $("eventos").innerHTML = eventos.length
        ? eventos.map(ev => {
            const quien = [ev.quien, ev.ip].filter(Boolean).join(" · ");
            return `<li class="${ev.resultado === "ERROR" ? "ev-error" : ""}">
                <span class="ev-hora">${hora(ev.fecha)}</span>
                <span class="ev-titulo">${esc(ev.accion)}${quien ? ` <span class="ev-hora">(${esc(quien)})</span>` : ""}</span>
                <span class="ev-desc">${esc(ev.descripcion || "")}</span>
            </li>`;
        }).join("")
        : `<li class="vacio">Sin eventos todavía.</li>`;
}

// ---------- Bucle de actualización ----------
async function actualizar() {
    try {
        const [estaciones, riegos, clima, operarios, eventos] = await Promise.all([
            pedir("/estaciones"), pedir("/riegos?en_curso=1"), pedir("/clima"),
            pedir("/operarios"), pedir(`/eventos?ultimos=${ULTIMOS_EVENTOS}`),
        ]);
        pintarResumen(estaciones, clima);
        pintarEstaciones(estaciones);
        pintarRiegos(riegos);
        pintarClima(clima);
        pintarOperarios(operarios);
        pintarEventos(eventos);
        pintarAvisos(calcularAvisos(estaciones, clima), null);

        document.querySelector("main").classList.remove("sin-datos-nuevos");
        $("estado-api").className = "pastilla pastilla-ok";
        $("estado-api").textContent = "API_Central conectada";
        $("actualizado").textContent = `Actualizado a las ${new Date().toLocaleTimeString("es-ES")}`;
    } catch (e) {
        // Fallo: dejamos los últimos datos a la vista (apagados) y avisamos. El siguiente intento es en 2 s
        const motivo = e instanceof TypeError ? "Sin conexión con el servidor del Front" : e.message;
        document.querySelector("main").classList.add("sin-datos-nuevos");
        $("estado-api").className = "pastilla pastilla-error";
        $("estado-api").textContent = "Sin datos nuevos";
        pintarAvisos([], motivo);
    } finally {
        setTimeout(actualizar, INTERVALO_MS);
    }
}

actualizar();
