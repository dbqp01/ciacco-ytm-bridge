# Contrato de integración con Ciacco

Auditoría estática de `ciacco-core` y escritorio en Ciacco v5, commit
`2fe70857`; referencia inicial del bridge: `b8c4ede` (Ola 1). Ola 3 implementa
el anuncio de Home progresivo del lado del bridge y fija ejemplos de protocolo
neutrales; el consumo por el host se verifica en su repositorio. **No es una
prueba de red/reproducción real.** Se mantiene la API v1.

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
| Capacidad de audio activa saturada | 503 | `upstreamUnavailable` + `Retry-After: 1` y `retryAfterMs: 1000` |

El bridge añade `code` y opcionalmente `retryAfterMs` al
mensaje fijo v1 `error` (`src/api_error.rs`). Un 429 lleva también
`Retry-After` (segundos); los clientes antiguos toleran campos adicionales.

**Límite del host auditado antes de Ola 3:** `HttpPluginAdapter::send_json_inner` en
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

## 3. Home progresivo: negociación versionada

El contrato vigente es GET /v1/home y `PluginHomeFeed`. La extensión
`src/home_progress.rs` del bridge expone GET /v1/home/progress solo con
`YTM_HOME_PROGRESS=1`; requiere gestión autenticada y sesión invitada
estable, sin inicio de sesión pendiente. De forma aditiva, GET /v1/health
anuncia `extensions: {"homeProgress":1}` únicamente a gestión y cuando se
cumplen esas mismas condiciones. Los probes públicos y restringidos no reciben
esta extensión, estado de cuenta ni disponibilidad del backend. El valor es
un entero de versión; su ausencia o un valor desconocido significa Home v1.
En Ola 4 el cliente opta por v2 con `X-Ciacco-Home-Protocol: 2`. Health de
gestión en invitado estable devuelve `extensions.homeProgress=2`,
`authenticated:false` y `homeGeneration` de 64 hexadecimales minúsculos
aleatorios. No se interpreta como credencial ni se registra/persiste; cambia en
cada nueva generación y reinicio. Sin opt-in se sigue anunciando versión 1.
V2 requiere `X-Ciacco-Home-Generation` en progress y en el eventual GET
clásico. El bridge compara ese identificador con la generación activa antes
de acceder a caché/construcción y al emitir el cuerpo; nunca deriva el fallback
condicionado a una consulta personalizada. Los éxitos v2 repiten el header,
`Cache-Control: no-store`; identificador inválido, repetido, obsoleto o sesión
no invitada se rechazan con 409. Health tampoco se cachea.
Devuelve NDJSON `application/x-ndjson`, `Cache-Control: no-store`,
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

**Puntos de integración auditados antes de Ola 3:**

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

**Extensión v1 y criterios de aceptación:**

1. Conservar v1 sin cambios. Negociar extensión optativa por proveedor y
   versión mediante el descriptor implementado de health de gestión
   `extensions.homeProgress=1`, tras autorizar capacidades Home y Health. No añadir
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
3. **Pendiente en una ola de UX:** pasar evento tipado `(providerId, requestId, phase, feed)` a desktop-ffi;
   agregar cancelación explícita por request ID y combinarla con InternetLease
   en el futuro HTTP. No depender de cancelar spawn_blocking ya iniciado.
   Reutilizar el patrón de cancelación por ID de artist_browse, pero sin
   compartir su token ni invalidar otros proveedores por cambiar de artista.
4. **Pendiente en una ola de UX:** CoreBridge conserva el request ID hasta final/error/cancelación; QML
   actualiza únicamente el registro de ese proveedor y generación vigente.
   Invalida/cancela al sustituir una carga, desactivar plugin, cambiar cuenta
   o revocar Internet. Si se cancela por navegación, nunca aplicar una fase
   posterior; no cancelar otras cargas de biblioteca necesarias por defecto.
   El preview puede mantener visible el contenido, pero sigue loading/partial
   hasta complete. Un error tardío no borra la última vista válida.
5. **Consumo implementado en el host, final-only:** health de gestión tiene
   un presupuesto de 1 s y el intento progresivo de 6 s. Se utiliza Home v1
   una sola vez ante ausencia de extensión o respuesta 404/405/501 previa al
   stream. Ante truncación, transporte, respuesta NDJSON inválida o demás
   fallos elegibles se repite el health (hasta 1 s); solo se vuelve a Home v1
   si sigue anunciando la misma versión; en v2 también debe coincidir el
   identificador exacto. Los éxitos v2 exigen el eco y un health final de hasta
   1 s con el mismo identificador; una respuesta v2 anunciada pero malformada
   no degrada en silencio a v1. Son terminales 401/403/409/429,
   `authUnavailable`, 503 tipado con espera y cancelación. Se mantienen el
   Bearer, origen, permisos e InternetLease; no se ejecutan dos cargas Home
   concurrentes. El parser no publica preview: conserva el contrato de un
   único resultado final con las capas UI/FFI y no añade un identificador de
   generación de cuenta en la respuesta host a UI. V2 rechaza un cambio de
   generación incluso si vuelve a invitado antes del re-probe (ABA) y evita
   fallback a otra cuenta entre revalidación y solicitud. No garantiza que
   el estado no cambie después del último control distribuido; v1 conserva
   la mitigación de estado observable sin garantía de época. La cancelación de navegación y
   publicación incremental requieren el contrato de eventos pendiente.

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

Los ejemplos neutrales de contrato se mantienen en
[`fixtures/bridge-v1-contract.json`](../fixtures/bridge-v1-contract.json), y se
copian byte por byte en los tests del host sin compartir implementación ni
enlazar dependencias GPL. Incluyen errores HTTP y `Retry-After`, negociación
health, registros NDJSON válidos y secuencias inválidas. Las verificaciones del
host y del bridge se reportan por separado; esto no acredita un proveedor real.

## Verificación de Ola 3

Referencia bridge `2b4ab5a`; referencia host `2fe70857`. Los cambios del host
se limitan a `crates/ciacco-core/src/plugins/` (runtime HTTP, módulos privados
de errores y Home, y fixture). El fixture neutral compartido es idéntico:
SHA-256 `7c811451fc7f32e8f8bf8f9e91a6e68bbbb5a3624ae47369db85a17f6af7ecaa`.

| Gate | Resultado |
|---|---|
| Bridge `git diff --check` y `cargo fmt -- --check` | 0 |
| Bridge `cargo clippy --all-targets --locked -- -D warnings` | 0, 5,91 s |
| Bridge `cargo test --locked` | 107 correctas / 0 fallos / 0 ignoradas (0,74 s de tests; 35,78 s total) |
| Bridge Clippy Android ARM64 | 0, 18,61 s |
| Bridge Clippy Android x86_64 | 0, 10,23 s |
| Host `cargo test -p ciacco-core --locked` | 600 correctas / 0 fallos / 2 ignoradas (11,68 s de tests; 160,22 s total) |
| Host `git diff -- crates/ciacco-core/src/plugins/` y `git diff --check` acotado | 0 |

El gate host emitió dos avisos preexistentes de `vendor/cpal` para WASAPI;
no se modificó ese código. Cargo.toml, Cargo.lock y la huella del diff y
estado fuera de la carpeta autorizada permanecieron idénticos. Revisión
adversarial independiente sin bloqueantes tras corregir 503 con Retry-After,
revalidación de Home tras fallo parcial y cancelación ambigua de cookies.
Las pruebas usan datos sintéticos/loopback, no sesiones reales. Queda
verificar compilación/enlazado y ejecución del servicio en Linux/macOS/Android
TV, rutas y permisos en dispositivos reales, y señales Unix (SIGTERM,
Ctrl+C); Android Clippy cruzado no verifica esas operaciones. No se ha
modificado el perfil Release ni las dependencias en esta ola.

## Ola 4: importación nativa y verificación

En el host MIT, `plugins::parse_playlist_import` analiza M3U/M3U8, CSV
(Exportify o genérico) y JSON estructurado. Conserva ocurrencias, metadata,
ISRC explícito y procedencia; los enlaces públicos reconocidos solo se
convierten en referencias de proveedor/ID. No abre rutas M3U ni hace fetch
arbitrario. Los límites de entrada son 4 MiB, 10.000 ocurrencias, 64 campos
CSV y 16 KiB por campo. HLS y referencias inseguras se rechazan.

`PluginManager::preview_playlist_import_matches` entrega resultados tipados
por pista (exactos local/remoto, probables con puntuación y motivos, o sin
coincidencia). Prioriza catálogo local con metadatos corroborados y consulta
solo proveedores explícitos autorizados cuando falta una coincidencia local
alta. El presupuesto es 4 proveedores/64 intentos de autorización, una
página/32 resultados por proveedor; no inicia servicios ni obtiene audio.
La puntuación es heurística, no probabilidad calibrada. Las variantes y
contradicciones limitan el score. ISRC exacto exige que ambas partes lo
proporcionen y que no haya conflicto fuerte. Los modelos `Track` y
`PluginTrack` actuales no lo exponen, por lo cual esta ruta nativa no inventa
identidades exactas de metadatos. No se persisten playlists ni asociaciones
sin una decisión posterior, y no se modificaron UI/FFI ni la base de datos.

### Gates finales

- Bridge base `6ae1a45`: `git diff --check`, `cargo fmt -- --check`,
  `cargo clippy --all-targets --locked -- -D warnings` (10,30 s) y
  `cargo test --locked` (121 correctas / 0 fallos / 0 ignoradas, 1,76 s
  de tests y 49,90 s total): exit 0.
- Bridge Android NDK 30.0.16248370/API 21: `cargo build --release --locked
  --target aarch64-linux-android` enlazado real, exit 0, 55,86 s, 13.526.952
  bytes frente a 13.198.168 de referencia (+2,49 %). Detalle ELF, SHA y
  reproducción: [android-build.md](android-build.md).
- Host base `2fe70857` con Ola 3 local: formato scoped de todos los Rust
  tocados, `git diff --check -- crates/ciacco-core/src/plugins/`,
  `cargo clippy -p ciacco-core --locked -- -D warnings` (7,20 s) y
  `cargo test -p ciacco-core --locked --lib plugins::` (110 correctas,
  0 fallos, 0 ignoradas, 506 filtradas; 4,40 s de tests, 50,35 s total):
  exit 0. Dos avisos preexistentes de `vendor/cpal` no modificados. Un
  intento concurrente tuvo un fallo de fixture SQLite corregido y un
  timeout del test histórico de cancelación; sin modificar ese test,
  la suite completa de plugins pasó al repetirla sin otro build simultáneo.
- Fixture neutral en ambos repos es byte-idéntico: SHA-256
  `92af63696b47a7e765417d4f1cecdce296cfe42cc5d7fd3286fb12cd7beddf1a`
  (verificado directamente en las dos copias).
- Revisión adversarial final sin bloqueantes; corrigió clasificación de
  rutas no locales, campo real lossless de cache, permisos privados Unix y
  generación durante logout. No cambió Cargo.toml/Cargo.lock del bridge ni
  los archivos protegidos del host; ambos árboles quedaron sin commit/push.

Ola 5: conectar warmup desde el transporte autorizado y medir latencia real
local↔streaming con fixtures, integrar la decisión/confirmación de playlist
con los APIs de biblioteca/FFI/UI fuera del alcance actual, ampliar evidencia
ISRC explícita y probar ejecución física en Android/TV y Unix. No se afirma
una mejora real de latencia de Internet ni se probaron sesiones personales.

### Ola 5: descubrimiento explícito de warmup v1

Health de gestión anuncia `extensions.streamWarmup:1` si la operación está
disponible, con independencia de Home progresivo y de la cuenta. La ausencia
o versión desconocida significa que el consumidor no intenta precargar. No se
devuelve al probe público ni al consumidor restringido, y el endpoint permanece
protegido por los permisos existentes de gestión. El valor de versión no se
retira por un slot temporalmente ocupado: el endpoint dará el 503 tipado con
espera sin hacer polling. Se mantienen POST `/v1/streams/warmup`, respuesta
`{ok:true,warmedBytes:0..262144}`, espera máxima de seis segundos y semántica
cancelable, sin una descarga de pista ni trabajo separado. El fixture neutral
compartido fija ejemplos de negociación y respuestas para consumidores de ambas
implementaciones; no acredita llamadas a proveedores ni reproducción real.

### Ola 5: integración del worker de precarga e importador

El host MIT usa `PluginManager::warmup_uri` con una operación simultánea,
callback de vigencia, permiso Stream/Health, InternetLease y época de fuente.
El probe ocupa hasta 1 s y el POST hasta 5 s, sin iniciar servicios ni esperar
una cola. El resultado está acotado a 256 KiB. Un 429 especulativo aplica una
espera propia, no cambia el cooldown de reproducción foreground.

Con autorización expresa para la excepción, solo `Player::run_plugin_prefetch`
en `crates/ciacco-core/src/player/mod.rs` llama a esa API desde el worker ya
existente. El callback compara secuencia, lease y época; se comprueba la
biblioteca local antes de la precarga y de cualquier fallback clásico. Cuando la precarga termina, no
se repiten resolve + Range: la implementación histórica no almacena el cuerpo
leído en el host. Para legacy/404 no soportado se conserva el camino clásico;
429, 503, timeout o cancelación abortan únicamente la especulación. Resolver
playback/lyrics permanece separado. Si una copia local aparece durante el POST,
el trabajo ya iniciado puede completar su presupuesto acotado; nunca cambia
la selección de reproducción local. Los tests sintéticos ejercen el worker.

El importador limita rutas y URI originales antes de normalizarlas; M3U no
abre ubicaciones ni inventa paths. El matcher conserva evidencia Unicode,
créditos explícitos feat./ft., versiones y duración relativa. Reutiliza
consultas exitosas idénticas solo dentro de la misma previsualización, sin
fusionar repeticiones ni ocultar versiones. Los resultados son DTO
serializables camelCase (solo Serialize), con posición, procedencia, score y
razones para futura UI/FFI. Sigue siendo previsualización sin escritura
implícita ni identidad exacta de metadatos sin ISRC autorizado.

El [banco Release de Ola 5](verification-ola5.md) y sus datos muestran la
latencia local de una caché real de disco tras reinicio y del warmup HTTP
sintético. No miden latencia de YouTube ni audio audible.
