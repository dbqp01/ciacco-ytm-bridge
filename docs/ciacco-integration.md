# Contrato de integración con Ciacco

Auditoría estática de `ciacco-core` y escritorio en Ciacco v5, commit
`2fe70857`; referencia del bridge: `b8c4ede` (Ola 1). **No es un cambio
implementado en Ciacco ni una prueba de red/reproducción real.** Las propuestas
son extensiones de la API v1, no un reemplazo del contrato existente.

## 1. Frontera y permisos (vigente)

Ciacco es MIT; el bridge es GPL-3.0-or-later y se ejecuta como proceso externo
HTTP. No importar ni enlazar RustyPipe, el resolvedor ni sus dependencias al
core. `crates/ciacco-core/src/plugins/runtime_http.rs` (comentario de módulo)
y `docs/integraciones/plugins.md` del host documentan este límite; su
`crates/ciacco-core/Cargo.toml` declara MIT. La separación técnica no acredita
derechos de reproducción, distribución o acceso al contenido.

Mantener ID `yt-music`, IDs remotos exactos sensibles a mayúsculas, URIs
`plugin://yt-music/…`, origen y calidad efectivos. No copiar las credenciales
de gestión al consumidor de coincidencias. El gestor usa la credencial local
vinculada a origen o una credencial configurada explícitamente; una credencial
de coincidencia nunca autoriza Home, biblioteca, cuenta ni letras.
`PluginManager::authorize_operation` en `crates/ciacco-core/src/plugins/mod.rs`
valida manifiesto, capacidad, sesión y permiso de Internet antes de crear el
proveedor. El supervisor usa `plugins/service.rs::probe_health`; puede recibir
un health público mínimo antes de descubrir la credencial. No deducir una
sesión autenticada a partir de health público ni usarlo para autorizar.

## 2. Errores y recuperación (vigente y deuda)

| Caso del bridge | HTTP | Código JSON |
| --- | ---: | --- |
| Credencial necesaria | 401 | `authRequired` |
| Sesión upstream no disponible | 503 | `authUnavailable` |
| Límite de consultas | 429 | `rateLimited` |
| URL/medio obsoleto | 410 | `staleStream` |
| Fallo upstream | 502 | `upstreamUnavailable` |

El bridge añade `code`, `retryable` y opcionalmente `retryAfterMs` al
mensaje fijo v1 `error` (`src/api_error.rs`). Un 429 lleva también
`Retry-After` (segundos); los clientes antiguos toleran campos adicionales.

**Límite actual del host:** `HttpPluginAdapter::send_json_inner` en
`crates/ciacco-core/src/plugins/runtime_http.rs` (rama no exitosa,
aprox. líneas 184–190) retorna `CoreError::Internal` con el estado HTTP,
descarta el cuerpo antes de aplicar el límite de 4 MiB y no lee Retry-After.
`crates/ciacco-core/src/contracts.rs::CoreError` no tiene variante tipada
para proveedores. `desktop-ffi/src/lib.rs::plugin_home_request` convierte
además el error en cadena. Esto impide diferenciar autenticación, rate limit
y medio obsoleto a nivel de producto aunque el bridge los emita correctamente.

**Propuesta para el host:**

- Decodificar solo códigos conocidos desde un cuerpo acotado (p. ej. 8 KiB,
  nunca ampliar el límite de respuestas exitosas) en el adaptador HTTP
  genérico. Validar código frente al estado; desconocido, malformado,
  difícil de leer o incompleto conserva el error HTTP genérico. No exponer
  URLs, payloads crudos, tokens ni mensajes arbitrarios de proveedores.
- La categoría de error y la espera opcional deben conservarse hasta el
  consumidor que las necesita; revisar todos los match exhaustivos de
  `CoreError`, FFI y UI al elegir la representación. Permitir compatibilidad
  con proveedores que solo emiten `error` o texto.
- En 429, interpretar segundos de `Retry-After` y/o `retryAfterMs`
  validado, con límite finito y espera conservadora de 30 s en ausencia
  de sugerencia válida. Si ambos son válidos, respetar el mayor. Aplicar
  enfriamiento por proveedor/origen, cancelar mediante InternetLease, no
  reintentar por cada candidato o por cada widget. No desbloquear una
  cola remota a base de más peticiones al mismo proveedor.
- No usar 401/403 como indicación universal de iniciar sesión; resolver
  la distinción entre permiso local y sesión externa en el servicio.
  Nunca tratar una respuesta de un proveedor como consentimiento.

`runtime_http.rs::resolve_media` ya envía `forceRefresh: true` en la
repetición (`resolve_stream_fresh`); en operación normal omite el campo.
`docs/integraciones/plugins.md` exige refrescar solo la pista exacta con
los mismos permisos y calidad solicitada. Desde Ola 1 el bridge acepta
el campo opcional; la caché de un medio local completo de gestión no vence
como una URL firmada. El consumidor de coincidencias recibe exclusivamente
su propio token y una URL de su scope. La recuperación sigue siendo acotada,
no fuerza acceso a contenido indisponible y no debe multiplicar consultas
tras un 429. Un error inicial antes de formar una respuesta Range puede
devolver categoría HTTP; una interrupción tras enviar cabeceras 206 es
fin de cuerpo fallido, no otro estado HTTP. El host debe conservar su
protección existente contra bucles y tomar el número de muestras realmente
entregadas como evidencia de reproducción.

## 3. Home progresivo: estado y negociación futura

El contrato vigente es GET /v1/home y `PluginHomeFeed`. La extensión
`src/home_progress.rs` del bridge expone GET /v1/home/progress solo con
`YTM_HOME_PROGRESS=1`; requiere gestión autenticada y sesión invitada
estable. Devuelve NDJSON `application/x-ndjson`, `Cache-Control: no-store`,
una pareja ordenada `{phase:"preview",feed:…}` y
`{phase:"complete",feed:…}`, o solo complete si la caché ya está resuelta.
El registro termina con LF, es de como máximo 1 MiB y admite hasta 32
estantes y 256 filas en total. La fase enriquecida no cambia identidades
ni ocurrencias; enriquecimiento y caché se asocian a auth_generation.
Una desconexión de la respuesta descarta el futuro de enriquecimiento de
esa respuesta; no implica que todo trabajo previo a enviar el body se
cancele inmediatamente. No interpretar preview o cierre prematuro como
inventario completo. El endpoint devuelve error si está desactivado o
deja de ser invitado.

**Dónde integrar en Ciacco (aún no hecho):**

| Archivo / símbolo | Estado vigente |
| --- | --- |
| `crates/ciacco-core/src/plugins/manifest.rs::PluginCapability` | Reconoce Home, no home_progress. |
| `crates/ciacco-core/src/plugins/mod.rs::PluginProvider::get_home`, `PluginManager::get_home` | Un único feed; valida capacidad, recorta a 16 estantes y 48 filas/estante, sanea origen de artwork. |
| `crates/ciacco-core/src/plugins/runtime_http.rs::get_home` | GET /v1/home mediante respuesta JSON completa. |
| `crates/ciacco-core/src/network.rs::InternetLease::run` | Cancela futuros al revocar Internet, incluso si se habilita otra vez. |
| `crates/desktop-ffi/src/lib.rs::plugin_home_request` | spawn_async y spawn_blocking; un resultado final, error en cadena; no expone cancelación Home. |
| `desktop/src/core_bridge.cpp::fetchPluginHome` y rama plugin_home | Guarda request ID por proveedor, descarta resultado tardío pero elimina solicitud al primer resultado. |
| `desktop/src/core_bridge.h` (pluginHomeReady/Failed, m_pluginHomeRequests) | Señal final por proveedor, no fase/generación. |
| `desktop/qml/Store.qml::refreshPluginHome`, onPluginHomeReady/Failed, normalizePluginHome | Cache por fuente, guardas loading/existe; un final, sin ID explícito en señal QML. |

**Extensión propuesta y criterios de aceptación:**

1. Conservar v1 sin cambios. Negociar extensión optativa por proveedor y
   versión, por ejemplo un descriptor opcional de health de gestión
   `extensions.homeProgress=1`, tras autorizar capacidad Home. No añadir
   aún un valor desconocido al enum PluginCapability de un manifiesto v1
   publicado: un cliente antiguo podría rechazar todo el manifiesto.
   La negociación debe estar vinculada a origen, identidad del plugin y
   estado invitado; ausencia o versión desconocida significa GET /v1/home.
2. Tras negociar, un parser streaming genérico y cancelable acepta únicamente
   Content-Type esperado, hasta dos líneas y 2 MiB acumulados (máximo 1 MiB
   por registro, LF incluido). Límite de bytes comprobado antes de reservar o
   deserializar; timeouts finitos. Validar `preview → complete` o solo
   `complete`; fases desconocidas, registros extra o truncados no se
   promocionan a éxito. Nunca permitir que una línea incompleta se presente
   como catálogo final. Conservar límites de filas, comprobación de artwork,
   permisos y separación library/descubrimiento en cada fase, mediante helper
   común con GET /v1/home. Reemplazar en lugar de concatenar estantes.
3. Pasar evento tipado `(providerId, requestId, phase, feed)` a desktop-ffi;
   agregar cancelación explícita por request ID y combinarla con InternetLease
   en el futuro HTTP. No depender de cancelar spawn_blocking ya iniciado.
   Reutilizar el patrón de cancelación por ID de artist_browse, pero sin
   compartir su token ni invalidar otros proveedores por cambiar de artista.
4. CoreBridge conserva el request ID hasta final/error/cancelación; QML
   actualiza únicamente el registro de ese proveedor y generación vigente.
   Invalida/cancela al sustituir una carga, desactivar plugin, cambiar cuenta
   o revocar Internet. Si se cancela por navegación, nunca aplicar una fase
   posterior; no cancelar otras cargas de biblioteca necesarias por defecto.
   El preview puede mantener visible el contenido, pero sigue loading/partial
   hasta complete. Un error tardío no borra la última vista válida.
5. Ante ausencia de extensión, 404/409 antes de preview o respuesta inválida,
   usar el Home v1 una sola vez si los permisos y generación siguen vigentes.
   Si el usuario canceló, se recibió 429 o cambió la sesión, no iniciar
   fallback por reflejo. En caída después de preview mantener parcial y
   ofrecer recarga acotada; evitar dos consultas completas concurrentes.
   Mantener Android y otros hosts con get_home v1 hasta acordar el contrato
   de eventos/compatibilidad.

## 4. Radio, preferencias y transición local

En Ciacco `player/dislike.rs::set_plugin_track_reaction_with_hint` persiste
la preferencia local e invalida la extensión de cola, avanzando la ocurrencia
actual tras un dislike nuevo. No envía likes/dislikes a la cuenta upstream.
`player/mod.rs` (bloque de extensión automática, aprox. líneas 4206–4295)
consume páginas con nextPage estrictamente creciente, filtra artistas
excluidos, aplica preferencias, re-ranking de sesión y usa related como
fallback. El bridge suministra candidatos y metadata real, no duplica el
algoritmo de sesión ni escribe historial upstream.

`player/mod.rs::resolve_plugin_local_track` obtiene una pista certificada
desde `db::verified_plugin_track` y comprueba que el archivo físico existe.
La tabla `PluginDownloadedCopy` protege equivalencias verificadas, no
permite deducir identidad a partir de título/artista o IDs reciclados.
No gestionar ni reescribir la biblioteca SQLite desde el bridge. Las
repeticiones de playlists son ocurrencias deliberadas; distinguir
solapamiento de páginas de repeticiones, preservar su orden e IDs exactos.

## 5. Próxima ola: prioridad y pruebas sin red externa

1. **P0, contrato de errores y permisos:** fixture HTTP de host con 401/403,
   429 + Retry-After, 410, 502/503, cuerpo desconocido y excesivo; comprobar
   categorías, espera/cancelación, que el antiguo sigue funcionando y que
   consumidores restringidos no adquieren permisos de gestión.
2. **P0, continuidad:** fixture de bytes no protegidos o sintéticos con
   resolución fresca y fallos HTTP, Range/206 y cierre de cuerpo; cubrir
   tres fallos consecutivos, seek, cancelación y offline. Afirmar solo lo
   ejercitado, no reproducibilidad real de upstream/WASAPI.
3. **P1, Home optativo:** fixtures con preview/complete, solo complete,
   chunks fragmentados, línea excesiva, truncación, orden inválido, cierre
   después de preview, cambio de plugin/cuenta, dos generaciones y revocación
   de Internet. Medir primer contenido visible y carga terminada con el mismo
   fixture frente a GET v1 antes de activar por defecto.
4. **P1, radio/identidad:** páginas repetidas, nextPage inválido y sin
   sucesores disponibles; comprobar re-ranking local, exclusión, coincidencia
   estricta de copia con archivo válido, y que playlists mantienen todas sus
   ocurrencias. Sin envío de feedback personal al bridge.
5. **P1, distribución:** matriz de binarios/artefactos verificados por
   plataforma, rutas y señales, política explícita loopback/LAN y autorización
   de destinos por host; validar Android/Android TV físicamente aparte de
   un cross-check. No publicar hashes ni capacidades antes de disponer de
   artefactos reales probados.

Estos pasos requieren una ola coordinada del repositorio Ciacco y del bridge;
este documento no afirma que el host ya consuma Home progresivo o los errores
tipados ni que se haya verificado el proveedor real.
