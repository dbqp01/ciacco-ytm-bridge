# ciacco-ytm-bridge

Plugin HTTP externo de **YouTube Music** para Ciacco v5 (`"runtime": "http"`).
Vive en su propio repo/proceso con su propia licencia (**GPL-3.0-or-later**, ver `LICENSE` y `NOTICE`): no enlaza ni contamina el núcleo MIT de Ciacco.

- **Catálogo y biblioteca (`rustypipe` 0.11.4 como dependencia Cargo):** inicio con estantes nativos (`/v1/home`), búsqueda, álbumes, playlists, artistas, radio, relacionados, letras y playlists/Me gusta/suscripciones de la cuenta, con paginación real por continuaciones. RustyPipe se actualiza cambiando la versión del crate, sin copiar ni mantener su código dentro del bridge.
- **Audio nativo en Ciacco:** `/v1/streams/resolve` intenta primero RustyPipe y comprueba que la URL acepte un `Range` más allá de los primeros 2 MiB. Si lo acepta, devuelve esa URL directa; Ciacco la reproduce con su `HttpRangeSource` + `SymphoniaDecoder` + motor/EQ/Sinestecia, como si fuera un FLAC local. No hay reproductor embebido ni audio "externo".
- **Descargas:** Ciacco descarga la misma pista resuelta a `downloads/<plugin>/...` y la indexa en la biblioteca.
- **Servicio gestionado (plug and play):** el manifiesto 0.4.0 declara `service.artifacts` con las URLs de release, SHA-256 y rutas de `ciacco-ytm-bridge.exe` y `yt-dlp.exe`. Tras la confirmación explícita del usuario, Ciacco los descarga, verifica el hash, los instala en `<app_data>/services/ytm-bridge/versions/...`, arranca el sidecar, espera `/v1/health` y supervisa el proceso. Al detener, desinstalar o cerrar Ciacco se termina el proceso hijo. No hace falta abrir una consola ni lanzar el bridge a mano.
- **Apagado por defecto:** el manifiesto declara `"defaultEnabled": false`; el plugin no se activa ni descarga nada hasta que el usuario confirma la conexión.

## Cómo resuelve el audio

1. **RustyPipe (`iOS`) y sonda de rangos:** RustyPipe resuelve la pista y el bridge pide un tramo pequeño más allá de los primeros 2 MiB. Si responde `206 Partial Content` con el `Content-Range` correcto, se usa esa URL. Esto mantiene a RustyPipe como fuente principal y permitirá aprovechar automáticamente una futura versión que corrija los rangos.
2. **Respaldo multimedia `yt-dlp.exe` (cliente `visionos`):** en RustyPipe 0.11.4 los demás clientes fallan en la extracción JS actual y las URLs `iOS` rechazan con `403` los rangos que empiezan pasados los primeros 2 MiB. Cuando la sonda lo detecta, el bridge pide a yt-dlp una URL `visionos`, que sí acepta `Range` arbitrarias. La URL se cachea en memoria hasta su expiración (máx. 6 h).
3. **Archivo local cacheado (`<cache>/media/*.m4a`):** si la URL directa falla, yt-dlp descarga la pista y el bridge la sirve por `GET /v1/media/{archivo}` con `Accept-Ranges`/`206`.
4. **RustyPipe directo como último recurso:** solo si no hay yt-dlp ni archivo cacheado. La reproducción puede quedar limitada a los primeros 2 MiB con la versión actual.

`dist/yt-dlp.exe` es un ejecutable independiente (Unlicense) que puede actualizarse con `.\dist\yt-dlp.exe -U`. Si `rustypipe-botguard` está en `PATH` o junto al ejecutable, rustypipe lo usa para tokens PO en las operaciones autenticadas.

## Uso rápido

La release publica tres archivos: `ciacco-ytm-bridge.exe`, `yt-dlp.exe` y `ytm-bridge-plugin.zip`. El ZIP solo contiene el manifiesto y es lo que instala el catálogo; el ejecutable y `yt-dlp.exe` los descarga y verifica Ciacco como servicio gestionado. Para probar a mano, descarga los ejecutables en una misma carpeta (por ejemplo `dist\`):

```powershell
.\dist\ciacco-ytm-bridge.exe token   # muestra (o crea) la credencial Bearer; normalmente no hace falta copiarla
.\dist\ciacco-ytm-bridge.exe         # sirve en http://127.0.0.1:47910
```

Variables de entorno:

| Variable | Por defecto | Uso |
|---|---|---|
| `YTM_BRIDGE_BIND` | `127.0.0.1:47910` | `host:puerto`; `:0` elige un puerto libre. Escucha en loopback. |
| `YTM_BRIDGE_TOKEN` | `sidecar.json` | Token Bearer explícito. Si se define, no se lee ni se escribe en disco. |
| `CIACCO_PLUGIN_TOKEN_DIR` | `%LOCALAPPDATA%\ciacco\plugins` | Raíz de credenciales compartida con el host (`<raíz>/<plugin-id>/sidecar.json`). |
| `CIACCO_PLUGIN_DATA_DIR` | no definido | Directorio de datos del servicio inyectado por Ciacco; la caché va en `<dir>\cache`. |
| `YTM_BRIDGE_TOKEN_DIR` | `<raíz>/ytm-bridge` | Sobrescribe directamente el directorio de este plugin; contiene `sidecar.json`. |
| `YTM_BRIDGE_CACHE_DIR` | `<CIACCO_PLUGIN_DATA_DIR>\cache` o `.rustypipe-cache` junto al exe | Caché de rustypipe, sesión y media cacheada. |

El token es obligatorio para todos los endpoints salvo `GET /v1/health` (que solo informa estado mínimo: `status`, `service`, `version`, `authRequired`, `serviceRunning`, `ytDlp`). Se genera una vez y se guarda atómicamente en `%LOCALAPPDATA%\ciacco\plugins\ytm-bridge\sidecar.json` con `{"pluginId":"ytm-bridge","origin":"http://127.0.0.1:47910","token":"..."}`. El host de Ciacco solo descubre la credencial si `pluginId` y `origin` coinciden exactamente con el manifiesto y la URL en uso, el plugin declara `auth` y `allowLocalhost`, y el origen es loopback literal. Por eso el modo automático usa `127.0.0.1:47910`; con `:0`, otro puerto o `YTM_BRIDGE_TOKEN` hay que configurar `baseUrl`/`bearerToken` en Ciacco. El bridge no imprime tokens ni URLs firmadas en sus logs.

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

Sin sesión funcionan catálogo público, radio, letras y reproducción. Las playlists guardadas, "Me gusta" y suscripciones de tu cuenta exigen cookies web; sin ellas `GET /v1/user/playlists`, `GET /v1/user/likes` y `GET /v1/user/subscriptions` responden `401`.

```powershell
.\dist\ciacco-ytm-bridge.exe set-cookies .\cookies.txt
.\dist\ciacco-ytm-bridge.exe login-oauth
.\dist\ciacco-ytm-bridge.exe auth-status
.\dist\ciacco-ytm-bridge.exe logout
```

Las cookies se importan manualmente y se guardan solo en el directorio de caché del bridge (junto a una copia `cookies.txt` para `yt-dlp` cuando el formato es Netscape). No se copian cookies del navegador automáticamente ni se registran en logs. Lo ideal es exportar `cookies.txt` desde una ventana privada y cerrar esa pestaña después. Las importaciones de playlists, Me gusta y suscripciones son de solo lectura: Ciacco crea playlists locales o marca coincidencias, pero no escribe likes, suscripciones ni playlists en YouTube. RustyPipe tampoco expone escritura remota para esas operaciones.

## Instalar en Ciacco

La vía normal es **Fuentes → Descubrir** (o el onboarding **Servicios de streaming**). Al confirmar **Instalar y conectar**, Ciacco instala el descriptor y su servicio gestionado tras verificar los SHA-256 del manifiesto. El catálogo público vive en `dbqp01/ciacco-plugin-catalog`.

Para probar el paquete local sin catálogo:

```powershell
ciacco plugin install .\dist\plugin
ciacco plugin search ytm-bridge "daft punk"
ciacco plugin download ytm-bridge <remoteId>
```

En el escritorio, `Fuentes → Instaladas` muestra el estado real (`Conectada`, `Detenida`, `Error`) y botones `Conectar`, `Reintentar` y `Detener`. El manifiesto usa `endpoint` `http://127.0.0.1:47910` (`baseUrl` opcional); `bearerToken` solo hace falta para un bridge remoto o con `YTM_BRIDGE_TOKEN`, porque el host descubre automáticamente `<plugins>/ytm-bridge/sidecar.json` si coinciden plugin y origen loopback. Declara `home`, `health`, `search`, `lyrics`, `stream`, `download`, `import_playlists`, `import_likes`, `import_subscriptions` y `auth`; desactivar el plugin, detener el servicio o cerrar Ciacco corta todo acceso.

## Endpoints

Todos requieren `Authorization: Bearer <token>` salvo `/v1/health`.

- `GET /v1/health`
- `GET /v1/home` — estantes para Home (éxitos, tendencias, artistas, mezclas, nuevos álbumes y videos)
- `GET /v1/search?q=&kind=track|video|album|playlist|artist|main&page=0` (con `next_page`)
- `POST /v1/streams/resolve` — cuerpo `{ "remoteId": "...", "quality": null | "low" }` → `{ url, headers, mime, bitrate, expiresAt }`
- `GET /v1/albums/{id}`
- `GET /v1/playlists/{id}` — recorre continuaciones (tope 200 páginas / 10 s) y marca `incomplete: true` si se corta; conserva lo importado
- `GET /v1/artists/{id}` — pistas, álbumes, playlists, artistas similares, radio y descripción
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
cargo clippy --release -- -D warnings
cargo test
cargo build --release
```

La lógica específica de YouTube Music, dependencias, pruebas, licencia (GPL-3.0-or-later) y ejecutables viven en este repositorio. Ciacco solo aporta el adaptador HTTP genérico, el motor nativo y el reproductor.
