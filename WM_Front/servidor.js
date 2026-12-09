// #######################################################################
// WM_Front: servidor del panel de control web
// #######################################################################
// Sirve la página (carpeta publico/) y hace de intermediario con API_Central: el navegador pide /api/estaciones
// y este servidor se lo pide a API_Central. Así el navegador solo necesita la dirección del Front, la de
// API_Central no está escrita en ningún sitio (llega por la variable API_CENTRAL_URL) y, si API_Central se cae,
// el Front sigue respondiendo y le dice al navegador que no está disponible.
// Sin librerías externas: solo módulos que trae Node.js (versión 18 o superior, que ya incluye fetch).
const http = require("http");
const fs = require("fs");
const path = require("path");

const PUERTO = parseInt(process.env.FRONT_PORT || "3000", 10);
const API_CENTRAL_URL = (process.env.API_CENTRAL_URL || "http://localhost:8000").replace(/\/$/, "");
const TIMEOUT_MS = 3000;  // el panel se refresca cada 2 s: no tiene sentido esperar mucho más
const CARPETA = path.join(__dirname, "publico");

// Solo estas rutas de lectura se reenvían a API_Central (el Front no escribe nada)
const RUTAS_API = new Set(["/estaciones", "/riegos", "/clima", "/operarios", "/eventos"]);

const TIPOS = { ".html": "text/html; charset=utf-8", ".css": "text/css; charset=utf-8",
                ".js": "text/javascript; charset=utf-8", ".svg": "image/svg+xml" };

// Para mostrar en la consola solo los cambios de estado de API_Central, no cada petición
let apiDisponible = null;

function responderJSON(res, codigo, datos) {
    res.writeHead(codigo, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
    res.end(JSON.stringify(datos));
}

async function reenviarAPI(req, res, ruta, consulta) {
    try {
        const respuesta = await fetch(API_CENTRAL_URL + ruta + consulta, { signal: AbortSignal.timeout(TIMEOUT_MS) });
        const cuerpo = await respuesta.text();
        if (apiDisponible !== true) {
            console.log(`[API_CENTRAL] Conectado con API_Central en ${API_CENTRAL_URL}`);
            apiDisponible = true;
        }
        res.writeHead(respuesta.status, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
        res.end(cuerpo);
    } catch (e) {
        // API_Central caída, inalcanzable o demasiado lenta: 502 (Bad Gateway) y el navegador lo muestra
        if (apiDisponible !== false) {
            console.log(`[API_CENTRAL] API_Central no disponible (${API_CENTRAL_URL}): ${e.message}`);
            apiDisponible = false;
        }
        responderJSON(res, 502, { error: "API_Central no disponible" });
    }
}

function servirFichero(res, ruta) {
    // path.normalize + comprobar la carpeta: así nadie puede pedir ../../etc/passwd
    const fichero = path.normalize(path.join(CARPETA, ruta === "/" ? "index.html" : ruta));
    if (!fichero.startsWith(CARPETA + path.sep)) {
        return responderJSON(res, 403, { error: "Ruta no permitida" });
    }
    fs.readFile(fichero, (error, contenido) => {
        if (error) {
            return responderJSON(res, 404, { error: "No encontrado" });
        }
        res.writeHead(200, { "Content-Type": TIPOS[path.extname(fichero)] || "application/octet-stream" });
        res.end(contenido);
    });
}

const servidor = http.createServer((req, res) => {
    const url = new URL(req.url, "http://front");
    if (req.method !== "GET") {
        return responderJSON(res, 405, { error: "Método no permitido" });
    }
    if (url.pathname.startsWith("/api/")) {
        const ruta = url.pathname.slice(4);  // "/api/estaciones" -> "/estaciones"
        if (!RUTAS_API.has(ruta)) {
            return responderJSON(res, 404, { error: "Ruta de la API no encontrada" });
        }
        return reenviarAPI(req, res, ruta, url.search);
    }
    servirFichero(res, url.pathname);
});

servidor.listen(PUERTO, "0.0.0.0", () => {
    console.log(`[INFO] WM_Front escuchando en el puerto ${PUERTO}. Datos de API_Central en ${API_CENTRAL_URL}`);
});

// Docker manda SIGTERM al parar el contenedor: cerramos ordenadamente
process.on("SIGTERM", () => {
    console.log("[CIERRE] WM_Front detenido");
    servidor.close(() => process.exit(0));
});
