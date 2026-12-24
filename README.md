# ciacco-ytm-bridge

Plugin HTTP externo de **YouTube Music** para Ciacco v5 (`"runtime": "http"`).
Vive en su propio repo/proceso con su propia licencia (**GPL-3.0-or-later**, ver `LICENSE` y `NOTICE`): no enlaza ni contamina el núcleo MIT de Ciacco.

- **Catálogo y biblioteca (`rustypipe` 0.11.4 como dependencia Cargo):** inicio con estantes nativos (`/v1/home`), búsqueda, álbumes, playlists, artistas, radio, relacionados, letras y playlists/Me gusta/suscripciones de la cuenta, con paginación real por continuaciones. RustyPipe se actualiza cambiando la versión del crate, sin copiar ni mantener su código dentro del bridge.
- **Estabilidad, precarga y Android (0.5.7):** errores tipados, credenciales acotadas por plugin, cachés con cuota y persistencia pública, negociación de `extensions.streamWarmup:1` y `homeProgress` v2 con token de generación, endurecimiento Range/403/429, binario Windows Release stripped (-31%) y publicación atómica de `sidecar.json` bajo SELinux en Android.
- **Catálogo público más ágil (0.5.6):** las consultas repetidas de páginas de artista y letras reutilizan respuestas públicas en memoria y agrupan solicitudes simultáneas. Inicio limita la espera por detalles opcionales sin quitar estantes ni canciones. La primera carga sigue dependiendo de las consultas de origen.
- **Canciones del artista (0.5.5):** el catálogo público se navega por ID de artista, con las páginas que YouTube Music expone. Requiere una compilación de Ciacco compatible con `artist_tracks`.
- **Home nativo y loudness en 0.5.4:** `/v1/home` consulta `FEmusic_home` (WEB_REMIX) para publicar los estantes reales de YouTube Music (“Clásicos inolvidables”, “Mixes de canciones” y equivalentes según región/cuenta), con respaldo de radio por pista semilla si el home nativo falla. Los estantes de biblioteca guardada (`user-albums`, `user-playlists`, `user-tracks`, `user-artists`) llevan `library: true`; el descubrimiento lleva `library: false` para no mezclarse con “Tu música”. `/v1/streams/resolve` expone `loudnessDb` y `durationMs`: Ciacco aplica la atenuación de normalización de YouTube solo al reproducir (nunca a los bytes descargados) y usa la duración para cola y sidecar. El `visitorData` sale de `music.youtube.com`, evitando los `403` de rangos que antes obligaban a `yt-dlp` en cada bloque.
- **Búsqueda rápida y portadas (desde 0.5.3):** la búsqueda de pistas devuelve la vista disponible con un presupuesto de enriquecimiento de 180 ms, completa el resto en segundo plano y actualiza la caché. Las imágenes se sirven mediante `/v1/artwork/{id}?v=2` con lista blanca de hosts de YouTube, verificación de tipo de imagen, deduplicación, caché versionada en memoria y en disco, y mejora de miniaturas (hasta 1080 px cuando la fuente lo permite). Los ítems incompletos se completan con `music_details`; si YouTube Music no publica un álbum, el campo queda vacío y no se inventa.
- **Audio nativo en Ciacco:** `/v1/streams/resolve` devuelve siempre una URL local estable (`/v1/audio/{remoteId}`) con `Range`/`206`. El bridge prefiere **Opus 251** (WebM, ~160 kbps, 48 kHz; sin remuestreo en Windows) y cae a **AAC 140** (~130 kbps, 44.1 kHz) cuando Opus no está disponible. Ciacco lo reproduce con su `HttpRangeSource` + `SymphoniaDecoder` + motor/EQ/Sinestecia, como si fuera un FLAC local. No hay reproductor embebido ni audio "externo".
- **Descargas:** Ciacco descarga la misma pista resuelta a `downloads/<plugin>/...` y la indexa en la biblioteca.
- **Servicio gestionado (plug and play):** el manifiesto del servicio declara `service.artifacts` con las URLs de release, SHA-256 y rutas de `ciacco-ytm-bridge.exe` y `yt-dlp.exe`. Tras la confirmación explícita del usuario, Ciacco los descarga, verifica el hash, los instala en `<app_data>/services/ytm-bridge/versions/...`, arranca el sidecar, espera `/v1/health` y supervisa el proceso. Al detener, desinstalar o cerrar Ciacco se termina el proceso hijo. No hace falta abrir una consola ni lanzar el bridge a mano.
- **Apagado por defecto:** el manifiesto declara `"defaultEnabled": false`; el plugin no se activa ni descarga nada hasta que el usuario confirma la conexión.

## Cómo resuelve el audio

1. **Proxy local estable:** `/v1/streams/resolve` no devuelve URLs de CDN ni depende de sondas de 2 MiB. Devuelve `http://127.0.0.1:47910/v1/audio/{remoteId}` con el mismo Bearer, `mime`, `bitrate` y `expiresAt: null`. Ciacco pide rangos a esa URL; el proxy responde `206` con `Content-Range`/`Content-Length` y sirve el primer byte en cuanto está disponible, sin descargar la pista completa.
2. **Resolución directa (`VISIONOS`) con respaldo RustyPipe (`iOS`):** el bridge consulta el reproductor de YouTube con el cliente `VISIONOS`, elige Opus 251 (o AAC 140 si no está) y usa su URL firmada de `googlevideo` para pedir rangos de 256 KiB bajo demanda. El `visitorData` se toma de `music.youtube.com`; con el visitante de `www.youtube.com`, YouTube devolvía `403` pasados ~768 KiB. Las peticiones concurrentes se deduplican por pista y el prefijo se cachea en memoria hasta 8 MiB. Si `VISIONOS` falla, RustyPipe 0.11.4 (cliente `iOS`, dependencia Cargo mantenida) resuelve la misma pista.
3. **Refresco y respaldo `yt-dlp.exe`:** si la URL caduca o responde `401/403/410/416`, el bridge pide una URL nueva y reintenta el rango sin reiniciar el proceso ni el reproductor. Si la vía primaria falla, `yt-dlp.exe` (cliente `visionos`, mismo itag) se resuelve de forma perezosa como respaldo y la pista queda fijada a esa fuente secundaria para los rangos siguientes, sin volver a sondear la primaria en cada bloque. No hay descarga completa previa.
4. **Archivos locales heredados:** `/v1/media/{archivo}` sigue sirviendo las descargas completas que existan en `<cache>/media/*.m4a` de versiones anteriores, con `Range`/`206`. La descarga completa ya no es el camino normal de reproducción.

La caché LRU admite hasta 8 pistas por bridge; no expulsa instancias activas. Cada pista permite 4 solicitudes de rango en vuelo; al cancelar se liberan sus permisos. Si las 8 están activas, una pista nueva recibe un 503 transitorio con reintento de 1 s. Los 429 comparten el periodo de espera por pista y los fallos de resolución se agrupan durante 2 s. La búsqueda
de tracks/videos devuelve primero la vista disponible y espera como máximo 180 ms
por el enriquecimiento de `music_details`; el resto continúa en segundo plano y
actualiza la caché de búsqueda. El arranque calienta en segundo plano el visitante
de VISIONOS y el cliente de búsqueda, sin bloquear `/v1/health`.

En una medición histórica de Release anterior a la Ola 2 con caché temporal, el arranque
caliente dejó la primera búsqueda `all` en 674 ms (frente a 1119 ms con la caché
fría anterior), `resolve` en 100 ms (frente a 603–686 ms) y el primer rango
`bytes=0-65535` en 1 ms cuando el prefijo ya estaba calentado. La decodificación
HTTP Range y el seek del WebM Opus con el motor nativo de Ciacco se validaron
además con una prueba Rust contra el proxy local.

`dist/yt-dlp.exe` es un ejecutable independiente (Unlicense) que puede actualizarse con `.\dist\yt-dlp.exe -U`. Si `rustypipe-botguard` está en `PATH` o junto al ejecutable, rustypipe lo usa para tokens PO en las operaciones autenticadas.

### Banco Release (Ola 2)

En Windows, el ejecutable Release pasó de **26.902.544 a 18.520.576 bytes**
(−31,16 %) con símbolos de distribución eliminados. En 3 pares sintéticos,
la memoria privada tras Range pasó de 40,30 a 39,16 MiB; el p50 de 8 seeks
simultáneos pasó de 0,868 a 1,114 ms. No son mediciones del proveedor real.
Consulta [el informe A/B y sus límites](docs/verification-ola2.md), los
[datos sintéticos](docs/verification-ola2-data.json) y el
[banco reproducible](bench/README.md).
### Ola 4: precarga, caché y contrato

- `POST /v1/streams/warmup` permite a gestión solicitar una precarga explícita,
  cancelable y acotada; reserva capacidad para el transporte. Ver el
  [contrato de streaming](docs/streaming-providers.md).
- [Caché pública persistente](docs/public-cache.md): datos públicos exactos,
  TTL y cuotas fijas; nunca persiste cookies ni URLs de audio firmadas.
- [Build Android ARM64 con NDK 30](docs/android-build.md): enlace real,
  arquitectura, dependencias y límites de despliegue seguro.
- [Integración con Ciacco](docs/ciacco-integration.md): Home v2 y API nativa
  de previsualización de importación de playlists.
### Ola 5: integración y medición de la precarga

El [informe Release reproducible](docs/verification-ola5.md) separa caché
persistente, RAM, primera respuesta Range y coste total de warmup. Los
fixtures usan metadata y bytes sintéticos en loopback. En el host, solo el
worker de precarga autorizado negocia `streamWarmup:1`; reproducir o alinear
letras conserva el camino existente.
## Uso rápido

La release publica tres archivos: `ciacco-ytm-bridge.exe`, `yt-dlp.exe` y un ZIP de manifiesto (en 0.5.7, `yt-music-0.5.7.zip`). El ZIP solo contiene el manifiesto y se puede instalar desde Plugins → Avanzado en un Ciacco compatible; el ejecutable y `yt-dlp.exe` los descarga y verifica Ciacco como servicio gestionado. Para probar a mano, descarga los ejecutables en una misma carpeta (por ejemplo `dist\`):

```powershell
.\dist\ciacco-ytm-bridge.exe token   # muestra (o crea) la credencial Bearer; normalmente no hace falta copiarla
.\dist\ciacco-ytm-bridge.exe         # sirve en http://127.0.0.1:47910
```

Variables de entorno:

| Variable | Por defecto | Uso |
|---|---|---|
| `YTM_BRIDGE_BIND` | `127.0.0.1:47910` | `127.0.0.1:puerto` o `[::1]:puerto`; puerto 0 elige uno libre. LAN/wildcard rechazados. |
| `YTM_BRIDGE_TOKEN` | `sidecar.json` | Token Bearer explícito. Si se define, no se lee ni se escribe en disco. |
| `CIACCO_PLUGIN_TOKEN_DIR` | Windows: `%LOCALAPPDATA%\ciacco\plugins`; Unix: `$XDG_DATA_HOME/ciacco/plugins` o `$HOME/.local/share/ciacco/plugins` | Raíz de credenciales compartida con el host (`<raíz>/<plugin-id>/sidecar.json`). |
| `CIACCO_PLUGIN_DATA_DIR` | no definido | Directorio de datos del servicio inyectado por Ciacco; la caché va en `<dir>\cache`. |
| `YTM_BRIDGE_TOKEN_DIR` | `<raíz>/yt-music` | Sobrescribe directamente el directorio de este plugin; contiene `sidecar.json`. |
| `YTM_BRIDGE_CACHE_DIR` | `<CIACCO_PLUGIN_DATA_DIR>/cache`, o el directorio `.rustypipe-cache` vecino si ya existe; de lo contrario, `<raíz>/yt-music/cache` | Caché de rustypipe, sesión y media cacheada. |
| `YTM_BRIDGE_DISABLE_YT_DLP` | no definido | `1` desactiva el respaldo opcional yt-dlp. |
| `YTM_BRIDGE_ALLOW_YT_DLP_PATH` | no definido | `1` permite la búsqueda en entradas absolutas de PATH si no existe un ejecutable vecino válido. |

Los overrides de ruta aceptan la cadena nativa del sistema sin recortar espacios ni perder nombres no UTF-8 en Unix. Usa directorios absolutos, privados y escribibles; los valores implícitos de `LOCALAPPDATA`, `XDG_DATA_HOME` y `HOME` relativos no se usan. El directorio de trabajo no es un sustituto cuando faltan rutas privadas o la ubicación del ejecutable. En Android/Android TV es obligatorio indicar el directorio de caché mediante `CIACCO_PLUGIN_DATA_DIR` o `YTM_BRIDGE_CACHE_DIR`, y preferiblemente indicar también la raíz de credenciales mediante `CIACCO_PLUGIN_TOKEN_DIR` o `YTM_BRIDGE_TOKEN_DIR`.

Se mantienen los tokens y orígenes válidos; `token` solo consulta el existente sin reescribir el origen de una instancia ya activa. Con puerto 0 y sin credencial persistida, primero hay que arrancar el bridge. Un sidecar malformado, ajeno, con origen no loopback literal, enlazado o de más de 16 KiB se rechaza sin sustituirlo. En Unix, los directorios privados nuevos usan permisos 0700 y los archivos secretos nuevos, 0600; los permisos de directorios ya existentes deben controlarse en el despliegue. En Windows se heredan las ACL de los directorios privados del usuario.

El token es obligatorio salvo el probe mínimo `GET /v1/health` (`ok`, `status`, `service`, `version`, `authRequired`, `serviceRunning`) y la excepción de portadas loopback descrita abajo. Se genera una vez y se guarda atómicamente en `%LOCALAPPDATA%\ciacco\plugins\yt-music\sidecar.json` con `{"pluginId":"yt-music","origin":"http://127.0.0.1:47910","token":"..."}`. El host de Ciacco solo descubre la credencial si `pluginId` y `origin` coinciden exactamente con el manifiesto y la URL en uso, el plugin declara `auth` y `allowLocalhost`, y el origen es loopback literal. Por eso el modo automático usa `127.0.0.1:47910`; con `:0`, otro puerto o `YTM_BRIDGE_TOKEN` hay que configurar `baseUrl`/`bearerToken` en Ciacco. El bridge no imprime tokens ni URLs firmadas en sus logs. El Bearer secundario (ytm-bridge/sidecar.json dentro del directorio de yt-music) no da acceso de gestión. Consulta el [alcance exacto, los errores tipados y la portabilidad](docs/streaming-providers.md). El soporte de código fuente en otros sistemas no implica que existan artefactos de distribución para ellos.

### CLI

```
ciacco-ytm-bridge.exe [serve]           Arranca el servidor HTTP
ciacco-ytm-bridge.exe token             Muestra el token Bearer (lo crea si no existe)
ciacco-ytm-bridge.exe login-oauth       Sesión YouTube por OAuth device flow
ciacco-ytm-bridge.exe set-cookies <f>   Importa cookies Netscape cookies.txt o header Cookie
ciacco-ytm-bridge.exe auth-status       Estado de cookies, OAuth y dependencias
ciacco-ytm-bridge.exe logout            Borra la sesión almacenada (cookies y OAuth)
ciacco-ytm-bridge.exe --help | --version
```

## Sesión de cuenta (opcional)

Sin sesión funcionan catálogo público, radio, letras y reproducción. OAuth permite conectar la cuenta desde Ciacco, pero las playlists guardadas, "Me gusta" y suscripciones exigen cookies web; sin ellas `GET /v1/user/playlists`, `GET /v1/user/likes` y `GET /v1/user/subscriptions` responden `401`. `GET /v1/auth/status` expone `libraryImportAvailable` para que la interfaz distinga ambas capacidades.

```powershell
.\dist\ciacco-ytm-bridge.exe set-cookies .\cookies.txt
.\dist\ciacco-ytm-bridge.exe login-oauth
.\dist\ciacco-ytm-bridge.exe auth-status
.\dist\ciacco-ytm-bridge.exe logout
```

Las cookies se importan manualmente y se guardan solo en el directorio de caché del bridge (junto a una copia `cookies.txt` para `yt-dlp` cuando el formato es Netscape). No se copian cookies del navegador automáticamente ni se registran en logs. Detén el bridge antes de cambiar la sesión por CLI: el perfil es de un único proceso. Una copia anterior queda inactiva mientras se comprueba la nueva; se restaura únicamente ante un error explícito del importador anterior al cambio de sesión; una cancelación de resultado ambiguo descarta la copia anterior por seguridad. Una terminación abrupta podría dejar una copia privada inactiva (no se reutiliza automáticamente); reimporta las credenciales que correspondan antes de activar de nuevo el servicio. Lo ideal es exportar `cookies.txt` desde una ventana privada y cerrar esa pestaña después. Las importaciones de playlists, Me gusta y suscripciones son de solo lectura: Ciacco crea playlists locales o marca coincidencias, pero no escribe likes, suscripciones ni playlists en YouTube. RustyPipe tampoco expone escritura remota para esas operaciones.

## Instalar en Ciacco

La vía normal es **Fuentes → Descubrir** (o el onboarding **Servicios de streaming**). Al confirmar **Instalar y conectar**, Ciacco instala el descriptor y su servicio gestionado tras verificar los SHA-256 del manifiesto. El catálogo público vive en `dbqp01/ciacco-plugin-catalog`.

Para probar el paquete local sin catálogo:

```powershell
ciacco plugin install .\dist\plugin
ciacco plugin search yt-music "<consulta>"
ciacco plugin download yt-music <remoteId>
```

En el escritorio, `Fuentes → Instaladas` muestra el estado real (`Conectada`, `Detenida`, `Error`), el panel **Cuenta de YouTube Music Bridge** con `Conectar cuenta` / `Cerrar sesión`, y botones `Conectar`, `Reintentar` y `Detener`. El panel ofrece el flujo OAuth device de Google (código y enlace de verificación) y distingue OAuth de las cookies necesarias para importar la biblioteca. El manifiesto usa `endpoint` `http://127.0.0.1:47910` (`baseUrl` opcional); `bearerToken` solo hace falta para un bridge remoto o con `YTM_BRIDGE_TOKEN`, porque el host descubre automáticamente `<plugins>/yt-music/sidecar.json` si coinciden plugin y origen loopback. Declara `home`, `health`, `search`, `lyrics`, `stream`, `download`, `import_playlists`, `import_likes`, `import_subscriptions` y `auth`; desactivar el plugin, detener el servicio o cerrar Ciacco corta todo acceso.

## Endpoints

Todos requieren `Authorization: Bearer <token>` salvo el probe mínimo `/v1/health` y las portadas servidas en loopback.

- `GET /v1/health` - el Bearer de gestión añade `authenticated`, `authMethod`, `ytDlp` y `extensions.streamWarmup:1` cuando está operativo el endpoint de precarga. Esa extensión es independiente de Home y de si hay cuenta; una saturación temporal no la desactiva. Solo si se habilita Home progresivo en invitado estable se añade `extensions.homeProgress:1`. Si el gestor opta por `X-Ciacco-Home-Protocol: 2`, se añade `extensions.homeProgress:2` y `homeGeneration` (identificador opaco de 64 hexadecimales minúsculos, efímero por proceso/generación). Health lleva `Cache-Control: no-store`; el probe público/restringido no expone estos detalles ni el identificador.
- `GET /v1/auth/status`, `POST /v1/auth/device` y `POST /v1/auth/logout` — sesión OAuth device y logout; `auth/status` expone `authenticated` y `libraryImportAvailable`
- `GET /v1/home` — estantes nativos de YouTube Music (`FEmusic_home`) con respaldo de radio/descubrimiento; cada estante declara `library: true|false` para separar biblioteca guardada de descubrimiento
- **Extensión optativa v1/v2:** `GET /v1/home/progress` solo con `YTM_HOME_PROGRESS=1`, sesión invitada estable y Bearer de gestión. Negociar la versión en health antes de llamar; ausente/desconocida, usar `GET /v1/home`. La extensión está desactivada por defecto. En v2 se envía `X-Ciacco-Home-Generation` con el identificador exacto de health tanto a progress como al fallback condicional `GET /v1/home`; ambos deben devolver el mismo header. Un identificador inválido, obsoleto o de otro proceso se rechaza con 409 antes de consultar el catálogo. El identificador no es un Bearer y no se persiste ni registra. Un único GET devuelve `application/x-ndjson`, con una línea opcional `{"phase":"preview","feed":{"shelves":[...]}}` y una línea final `{"phase":"complete","feed":{"shelves":[...]}}`. Caché o fallback pueden devolver solo la línea final.
  El orden, IDs y ocurrencias quedan fijos; al terminar solo pueden cambiar título, artistas, álbum, duración y portada de las pistas enriquecidas. Cada línea acaba en LF, con límite de 1 MiB, 32 estantes y 256 filas. No se recortan filas. La caché usa solo el resultado completo, no vacío y sin fallos de fuente de la misma generación de invitado.
  Sin Bearer responde 401; credencial secundaria, 403; desactivado sin condición, 404; con cuenta conectada, inicio de sesión pendiente, identificador inválido u obsoleto o cambio de sesión antes de la respuesta, 409. Un snapshot inicial que no cabe da 422. Ciacco publica únicamente `complete`, sin exponer el preview a la UI. Tras extensión no anunciada, usa el GET antiguo; tras 404/405/501 sin stream usa un único fallback (condicional en v2). Ante truncación u otro fallo elegible, reconsulta health de gestión (hasta 1 s) y solo recurre al fallback si la versión y, en v2, la generación coinciden. En v2 comprueba el eco y vuelve a consultar health antes de devolver el resultado final. No hace fallback ante 401/403/409/429, `authUnavailable`, saturación tipada 503 con espera o cancelación. V1 conserva la compatibilidad anterior; no tiene la misma garantía de generación. Clientes sin negociación y con cuenta siguen usando `GET /v1/home`.
- `GET /v1/search?q=&kind=track|video|album|playlist|artist|main&page=0` (con `next_page`)
- `POST /v1/streams/resolve` — cuerpo `{ "remoteId": "...", "quality": null | "low" }` → `{ url: "http://127.0.0.1:47910/v1/audio/...", headers, mime, bitrate, loudnessDb?, durationMs?, expiresAt: null }` (proxy local estable; Opus 251 ~160 kbps WebM es la ruta preferida y AAC 140 ~130 kbps el respaldo; `loudnessDb` solo se aplica al reproducir en Ciacco y no altera las descargas)
- `GET /v1/audio/{remoteId}` — proxy de audio con `Range`/`206`, `Content-Range`, `Content-Length` y `416` fuera de rango; requiere Bearer
- `GET /v1/artwork/{id}?v=2` — proxy de portadas con caché versionada en memoria/disco, `Content-Type` de imagen y `Cache-Control` inmutable; en loopback no requiere Bearer porque el `<Image>` de QML no envía cabeceras, fuera de loopback sí
- `GET /v1/albums/{id}`
- `GET /v1/playlists/{id}` — recorre continuaciones (tope 200 páginas / 10 s) y marca `incomplete: true` si se corta; conserva lo importado
- `GET /v1/artists/{id}` — pistas, álbumes, playlists, artistas similares, radio y descripción
- `GET /v1/artists/{id}/tracks?page=0` — canciones por ID de artista, sin iniciar sesión en YouTube. Sigue la lista de canciones que el propio perfil publica, con continuaciones reales: `{ tracks, nextPage, coverage, incomplete }`. Usa `nextPage` mientras esté presente; `coverage: "popular"` significa que el perfil no publicó una lista de canciones y solo se devuelven las populares. `incomplete: true` indica ese caso o que se alcanzó el límite de páginas (0–50). No es un inventario de todas las grabaciones que existen en YouTube.
  Ciacco activa esta ruta con la capacidad opcional `artist_tracks`. Las versiones 0.5.5, 0.5.6 y 0.5.7 la declaran en su ZIP de instalación manual. Mantén 0.5.4 si tu Ciacco aún no reconoce `artist_tracks`. Para cada versión, recompila el bridge Windows en Release, regenera el paquete y su manifiesto con las URLs y las sumas SHA-256 de los artefactos correspondientes y comprueba la ruta de catálogo en invitado. Actualiza el registro solo cuando los hosts de distribución sean compatibles.
- `GET /v1/radio/{track|artist|playlist}/{id}`
- `GET /v1/related/{id}`
- `GET /v1/lyrics/{id}`
- `GET /v1/user/playlists?page=0`, `GET /v1/user/likes?page=0` y `GET /v1/user/subscriptions?page=0` — requieren cookies de sesión; suscripciones devuelve `{ artists, tracks, nextPage }`
- `GET /v1/media/{filename}` — sirve media local cacheada con `Range`/`206`

## Prueba de extremo a extremo (`probe/`)

Crate de desarrollo aislado que demuestra que una pista remota entra a la cola nativa de Ciacco entre dos FLAC locales y pasa por el mismo motor (pausa, seek remoto, medidores, EQ, orden de cola intacto):

```powershell
# Requiere un checkout hermano de Ciacco llamado ..\Ciacco-dev y un bridge en marcha
$env:CARGO_TARGET_DIR = "..\Ciacco-dev\target"
cargo test --manifest-path probe\Cargo.toml --no-run
$env:YTM_PROBE_URL="http://127.0.0.1:47910"; $env:YTM_PROBE_TOKEN="<token>"
$env:YTM_PROBE_TRACK="fa5IWHDbftI"; $env:YTM_PROBE_LOCAL_FLAC="C:\ruta\sintetico.flac"
cargo test --manifest-path probe\Cargo.toml -- --nocapture --test-threads=1
```

## Compilar y licencia

```powershell
cargo fmt --all -- --check
cargo clippy --release --locked -- -D warnings
cargo test --locked
cargo build --release
```

La lógica específica de YouTube Music, dependencias, pruebas, licencia (GPL-3.0-or-later) y ejecutables viven en este repositorio. Ciacco solo aporta el adaptador HTTP genérico, el motor nativo y el reproductor.
