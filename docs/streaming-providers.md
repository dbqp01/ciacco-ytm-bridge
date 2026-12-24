# Streaming y proveedores externos

## Decisión de arquitectura

Ciacco es la aplicación multiproveedor. **Streaming** es una categoría de fuentes,
no una afirmación de que una pista proceda de un proveedor distinto del real.
YouTube Music debe seguir identificándose como origen del catálogo y del audio,
incluido cuando otro conector lo utilice mediante una coincidencia explícita.

El objetivo de inscripción unificada es un facade de **descubrimiento, cuentas e
importación**, no un resolvedor global que mezcle fuentes silenciosamente.
No se debe centralizar en ese facade el acceso a las sesiones de todos los servicios.

## Límites que ya existen

- Cada plugin publica sus propias capacidades. Un facade no hereda por nombre las
  capacidades de otros plugins instalados.
- Las URIs persistentes contienen el ID del plugin que resuelve la reproducción.
- El modelo actual de autenticación representa una única sesión por plugin. No
  expresa cuentas independientes para Apple, Spotify, Qobuz, etc. detrás de una
  misma tarjeta sin ambigüedad.
- El supervisor gestiona un servicio por plugin. Un paquete compuesto necesita un
  manager que supervise correctamente a todos sus hijos y sus artefactos sean
  versionados y verificados antes de la instalación.
- La importación es ya paginada y acepta progreso parcial. NDJSON, por sí solo,
  no hace las escrituras transaccionales ni reanudables.

Consecuencia: no se sustituye el modelo actual por un “plugin universal” que
pretenda cubrir esas limitaciones ocultando la fuente o el estado parcial.

## Fases de implementación

### 1. Compatibilidad y aislamiento de YouTube Music

Mantener el ID público actual `yt-music` para consumidores actuales y ofrecer un
adaptador local de compatibilidad para `ytm-bridge`. No copiar la credencial de
gestión del core a un consumidor secundario.

La credencial de compatibilidad debe ser independiente y limitarse a catálogo y
audio necesarios para la coincidencia. No debe poder consultar biblioteca,
iniciar login, importar cookies ni cerrar la sesión de Google. La salida de la
sesión revoca o retira las credenciales auxiliares asociadas, según su contrato.

`plugin://yt-music/...`, los datos del core y el nombre técnico del ejecutable no
deben cambiarse como ejercicio de branding. El texto visible sí puede presentarse
como **Streaming — YouTube Music**, preservando la atribución de la fuente.

#### Alcance actual de coincidencia de audio

La credencial secundaria tiene exclusivamente este alcance:

- GET /v1/health (estado mínimo; el probe sin credencial recibe el mismo informe).
- GET /v1/search (con sus parámetros de consulta).
- POST /v1/streams/resolve.
- GET /v1/audio/{id}, con ID ASCII alfanumérico, guion o subrayado (1–128 caracteres).

No hereda permisos sobre letras, home (incluido progress), biblioteca,
cuentas, portadas, media cacheada, ni otros métodos o rutas (HEAD incluido).
El resolvedor devuelve al consumidor secundario su propio Bearer restringido
y una URL de audio dentro del alcance; nunca la credencial de gestión.
Solo la credencial de gestión obtiene `authenticated`, `authMethod` y `ytDlp`
en health. Con `YTM_HOME_PROGRESS=1` y una sesión invitada estable, health de
gestión añade `extensions.homeProgress:1`. En caso contrario (incluido
inicio de sesión pendiente) omite esa capacidad de Home. Por separado, anuncia
`extensions.streamWarmup:1` si la precarga está operativa, con o sin sesión y
sin depender de la opción Home. Una capacidad saturada temporalmente permanece
anunciada; una precarga no disponible de forma permanente no. El probe público y el consumidor
restringido nunca reciben ese descriptor ni detalles de cuenta/backend.
Con el header de negociación `X-Ciacco-Home-Protocol: 2`, gestión en invitado
estable recibe versión 2 y `homeGeneration`: identificador aleatorio opaco de
64 hexadecimales minúsculos, asociado a la generación de autenticación y este
proceso, solo en memoria. No es ni sustituye al Bearer. Se envía como
`X-Ciacco-Home-Generation` en progress y fallback clásico condicional; la
respuesta debe repetirlo, y el servidor comprueba generación/estado antes de
leer caché, consultar y emitir el cuerpo. Health y respuesta condicional no se
almacenan por intermediarios (`Cache-Control: no-store`). Un cambio de cuenta,
reinicio o header inválido implica conflicto 409, no una consulta de nueva cuenta.

Los errores HTTP conservan `error` para clientes v1 y añaden `code`
camelCase y, cuando corresponde, `retryAfterMs`. Los códigos
incluyen `authRequired` (401: Bearer local ausente/inválido o cuenta web requerida, con mensajes fijos distintos), `authUnavailable` (503: sesión upstream no utilizable), `rateLimited` (429),
`staleStream` (410) y `upstreamUnavailable`. No transportar mensajes crudos,
tokens ni URLs firmadas de upstream. Un `Retry-After` de segundos o fecha
HTTP válida se convierte en milisegundos respecto de la hora actual, con
límite de 24 h. Las fechas pasadas dan 0; si falta el valor o no es válido,
se utilizan 30 s.

Home devuelve las secciones útiles aunque fallen otras fuentes, pero no
almacena como definitivas las respuestas parciales por error ni las vacías.
Si ningún origen devuelve secciones útiles, el error de origen accionable
(por ejemplo, `rateLimited`) conserva su estado y `Retry-After`. En
`/v1/home/progress`, cuando está habilitado, exige una sesión de invitado;
`complete` significa
que el snapshot de presentación quedó finalizado, no que todos los orígenes
respondieron correctamente. Una desconexión cancela la actualización pendiente;
un cambio de generación de autenticación impide emitir o guardar ese snapshot.
El descriptor está desactivado por defecto. El host negocia solo con sus permisos
de Home y Health y el Bearer de gestión; versión desconocida o ausencia implica
el contrato `GET /v1/home` original. El fixture neutral compartido en
[`fixtures/bridge-v1-contract.json`](../fixtures/bridge-v1-contract.json) fija
ejemplos de health, errores y NDJSON para pruebas de interoperabilidad.
El host v2 exige eco exacto y health final de la misma generación antes de
publicar el snapshot; un fallback también queda condicionado a esa generación.
Nunca cambia a una cuenta nueva en una solicitud obsoleta. V1 sigue compatible
sin este identificador; una transición posterior al último control distribuido
sigue requiriendo cancelación/eventos de navegación en la UI.

POST /v1/streams/resolve acepta `forceRefresh: true` opcional para solicitar
una resolución fresca del ID exacto; el contenido completo ya cacheado por
una solicitud de gestión no necesita resolver URL. El proxy limita
reintentos y no multiplica solicitudes ante 429. Refrescar no garantiza
disponibilidad ni altera el permiso de acceso del proveedor.

#### Calentamiento explícito de una pista

El cliente negocia la versión entera `extensions.streamWarmup:1` en health de
gestión antes de llamar. Ausente o versión distinta significa que no debe
solicitar precarga; no se cambia el contrato de `streams/resolve`. El host
mantiene los permisos de exploración y audio, la credencial y el origen del
proveedor; el anuncio nunca habilita acceso por sí solo. POST
`/v1/streams/warmup`, solo con Bearer de gestión, acepta
`{"remoteId":"ID","quality":"high"}` (`quality` es opcional y usa la misma
selección de archivo local que resolve). Devuelve HTTP 200
`{"ok":true,"warmedBytes":262144}` cuando dispone de los primeros bytes
validados de la pista; `warmedBytes` se limita a 256 KiB o al tamaño de
la pista si es menor, y puede ser 0 si existe un archivo completo en media.
No promete descargar el contenido completo, ni escribe archivos de audio.

Es una petición aguardada y cancelable, sin cola ni tarea en segundo plano.
Un cliente que deja de necesitar la siguiente pista debe cancelar la petición;
el bridge limita el trabajo a seis segundos. Una segunda preparación simultánea,
un objetivo ya activo o siete pistas vivas reciben un 503 local
`upstreamUnavailable` con `Retry-After: 1` (`retryAfterMs: 1000`). El último
slot queda reservado para reproducción; únicamente se pueden expulsar entradas
inactivas. El prefijo reutiliza el mismo proxy, identidad de representación,
validación Range y espera ante 429 que una solicitud de reproducción. Los
errores de URL vencida y rate limit conservan su código tipado.

El endpoint no es accesible al consumidor secundario de coincidencia de audio.
No se precarga por reproducción, radio, búsqueda o navegación de forma
autónoma desde el bridge. La llamada del host es opcional, cancelable y no
reintenta ni sondea una saturación/429. Los ejemplos wire neutros compartidos
están en [`fixtures/bridge-v1-contract.json`](../fixtures/bridge-v1-contract.json),
incluyendo hit en disco (0), prefijo validado, errores de credencial, parámetro,
capacidad y flujo vencido.

El proxy conserva hasta 8 instancias de pista; solo las inactivas se
pueden expulsar. Cada pista admite 4 peticiones de rango simultáneas.
Si todas las instancias están ocupadas, un nuevo ID recibe 503 local
`upstreamUnavailable` con `retryAfterMs: 1000`, no un 429 del proveedor.
Un 429 real comparte su espera por pista; un fallo de resolución no
activa nuevos intentos durante 2 s. La cancelación libera permisos y
los cuerpos incompletos no entran en el prefijo cacheado. No se impone
un límite global adicional a todos los hosts/operaciones de catálogo.

### 2. Módulos comunes, sin un binario universal

Reutilizar `ciacco-provider-kit` y el bridge externo para:

- Iteración y cancelación de páginas.
- IDs estables y deduplicación conservadora.
- Errores tipados, `retryable` y `retryAfterMs`.
- Rangos HTTP y validación de longitud.
- Sesión y caché privadas por proveedor.
- Fixtures y pruebas de compatibilidad.

Las repeticiones deliberadas de una canción en una playlist no son errores de
paginación: se conservan su orden y ocurrencias. La coincidencia entre servicios
es una elección explícita y devuelve la procedencia efectiva del audio.

### 3. Descubrimiento agrupado en el catálogo

Mostrar los conectores existentes bajo **Streaming**, conservando una tarjeta,
manifiesto, proceso y sesión por proveedor. Una instalación por lote debe revisar
todas las licencias, orígenes y hashes. Un fallo parcial se muestra como parcial;
no se desinstala silenciosamente lo que ya estaba funcionando.

Esta fase no requiere un agregador de reproducción y no atribuye a YouTube Music
la capacidad de importar desde servicios que no implementan esa función.

### 4. Facade de inscripción e importación con contrato v2

Mantener v1 intacta y negociar una extensión pequeña. El facade no descarga
componentes de manera implícita fuera del registro de Ciacco.

Contrato mínimo:

- `providerId` y `accountId` local estable, no secreto; nunca funciona como Bearer.
- Estado de conexión, permisos de importación y salud por proveedor y cuenta.
- Descriptores estáticos de componentes: ejecutable, versión, hashes, licencia.
- Job de importación con `cursor`, `limit`, `nextCursor`, `complete`, `revision`
  y origen estable `(providerId, remoteId)`.
- Aplicación por lotes transaccionales en el core, cuando el contrato v2 exista.
- Reanudación idempotente y orden estable. Nunca escribir mdb desde un plugin.
- Reconciliación destructiva solo tras una sincronización completa y consentimiento
  explícito; un lote o una página no constituye un inventario autoritativo.

El core puede seguir encargado de persistencia, reproducción y administración de
plugins. No necesita conocer APIs de cada proveedor ni ejecutar un resolvedor
universal. Los motores frágiles permanecen en procesos sustituibles externos.

## Durabilidad y límites del “blindaje”

La separación de procesos, licencias y actualizaciones reduce acoplamiento y
superficie de daño; no garantiza inmunidad frente a bloqueos, cambios de YouTube,
reclamaciones legales o indisponibilidad de una cuenta.

Prioridades técnicas:

- Preferir helpers entregados junto al servicio y verificados por Ciacco. La
  ejecución mediante `PATH` debe ser una opción explícita, no confianza implícita.
- Redactar errores de upstream antes de propagarlos a logs o diagnósticos.
- No incluir tokens, cookies, URLs firmadas ni cachés privadas en soporte/reportes.
- Identificar componentes, fuentes y licencias por artefacto; firmar releases y
  fijar revisiones de dependencias además de versiones o hashes de paquetes.
- Exponer `unavailable`, `authRequired`, `rateLimited`, `incomplete` y
  `engineChanged` como estados, sin convertir todos en un error intenso de audio.
- Probar parsing, migraciones, rangos y contratos con fixtures sin credenciales.
  Las pruebas reales contra cada proveedor son una fase separada y no silenciosa.

No se debe presentar como durabilidad la evasión de controles de una plataforma.
La supervivencia práctica consiste en admitir indisponibilidad, conservar los datos
locales y poder sustituir un motor sin perder biblioteca, sesiones ni identidades.

## Portabilidad y distribución

El proceso externo acepta bind literal `127.0.0.1` o `[::1]` (puerto 0
permitido). No abre un servicio HTTP directamente en LAN o wildcard:
las credenciales requieren transporte privado. Un despliegue remoto
necesita túnel/proxy autenticado con TLS y ACL explícita, incluidas las
rutas de diagnóstico públicas en loopback.

`yt-dlp` es opcional: detecta un binario vecino con el sufijo nativo del
sistema; `YTM_BRIDGE_ALLOW_YT_DLP_PATH=1` autoriza la búsqueda en PATH y
`YTM_BRIDGE_DISABLE_YT_DLP=1` desactiva ambos caminos. La detección
de rustypipe-botguard acepta el ejecutable vecino o la primera coincidencia
en una entrada absoluta de PATH. Se entrega la ruta absoluta elegida a
RustyPipe o se desactiva BotGuard si no existe una opción válida, evitando
su descubrimiento implícito desde el directorio de trabajo. La comprobación
propia tiene un límite de dos segundos; la dependencia puede volver a
examinar el ejecutable elegido. Si la construcción con el helper falla
(por ejemplo, por versión de API incompatible), se intenta una sola vez
sin BotGuard y se informa la disponibilidad efectiva. No se instala
software adicional automáticamente.
Ctrl+C y SIGTERM en Unix cierran el servidor con drenaje acotado.

Las rutas explícitas conservan sus bytes nativos y espacios; se ignoran
los defaults relativos de `LOCALAPPDATA`, `XDG_DATA_HOME` y `HOME`.
La caché autónoma existente junto al ejecutable se conserva; una nueva
instalación intenta usar `<raíz de plugins>/yt-music/cache`. No se toma
el directorio de trabajo como fallback si falla la detección del ejecutable.
Los secretos se publican mediante temporales privados (0600 y directorios
nuevos 0700 en Unix; ACL heredada del perfil privado en Windows), sin
sobrescribir un sidecar inválido ni una creación concurrente. El host debe
proporcionar directorios privados: no se reparan permisos globalmente ni
se sigue un enlace a un archivo de credenciales. Un token de gestión nunca
puede ser igual al token restringido, incluso al configurar un token manual.
`token` devuelve el existente sin alterar el origen registrado.

El manifiesto 0.5.6 contiene artefactos publicados de Windows; no se
han sustituido esas URLs/hashes ni se anuncian builds inéditos. Linux
y macOS requieren builds y empaquetado probados. Android y Android TV
requieren bins compatibles con ABI, ejecución bajo las restricciones
del sistema y directorios privados escribibles mediante
`CIACCO_PLUGIN_DATA_DIR` y `CIACCO_PLUGIN_TOKEN_DIR` (o los overrides
`YTM_BRIDGE_CACHE_DIR` y `YTM_BRIDGE_TOKEN_DIR`).

La compilación Android activa `bindgen` únicamente en `rquickjs-sys 0.9.0`
(puesto que esa versión no incluye bindings Android pregenerados). Se requiere
un NDK, el target Rust correspondiente y LLVM/libclang en el equipo de build.
Configura `LIBCLANG_PATH`, el sysroot del NDK y, si clang no detecta sus headers
integrados, su directorio de recursos mediante `BINDGEN_EXTRA_CLANG_ARGS`.
Los builds de escritorio no activan esa dependencia de compilación. El
lockfile incluye su resolución, sin actualizar las versiones preexistentes.

Consulta [la verificación de build Android y despliegue seguro](android-build.md)
para los resultados de enlace cruzado y los límites de Android/Android TV.

Para verificar el código sin empaquetarlo se usa `cargo check --locked --target
<aarch64-linux-android | x86_64-linux-android>` (ejecutar por separado para cada
triple). En compilación cruzada, `CC_<triple>` y `AR_<triple>` (guiones
reemplazados por guiones bajos) deben apuntar a clang y llvm-ar del NDK;
`CFLAGS_<triple>` selecciona el target/API y sysroot. Si se usa otro LLVM
para Bindgen, el `-resource-dir` debe corresponder al LLVM de `libclang`.
Para el gate de lint cruzado, instala ambos targets y verifica uno por uno,
con el mismo entorno NDK/LLVM explicado arriba:

```sh
rustup target add aarch64-linux-android x86_64-linux-android
cargo clippy --all-targets --locked --target aarch64-linux-android -- -D warnings
cargo clippy --all-targets --locked --target x86_64-linux-android -- -D warnings
```

Un check o lint exitoso no verifica enlazado, empaquetado ni ejecución en un teléfono
u Android TV.

[Contrato de integración con Ciacco](ciacco-integration.md).

## Verificación de rendimiento de Ola 2

El [informe Release A/B](verification-ola2.md) recoge el tamaño exacto del
binario (−31,16 %), memoria y latencias sintéticas, incluidas las regresiones
pequeñas de seeks y los motivos para mantener los workers adaptativos.
El [banco reproducible](../bench/README.md) no usa datos privados ni tráfico
externo; no acredita latencia de Internet ni ejecución física Android/TV.

La [caché pública de disco](public-cache.md) de Ola 4 conserva fichas de artista
y letras invitadas exactas durante su TTL; no persiste consultas arbitrarias,
cursores ni material de autenticación.
