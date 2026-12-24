# Android / Android TV: compilación cruzada del proceso bridge

El bridge es un proceso HTTP externo GPL-3.0-or-later. Un ejecutable para Android
no significa que el host MIT de Ciacco enlace sus dependencias ni que el bridge
esté ya empaquetado dentro de un APK.

## Windows → Android ARM64 (NDK r30)

Entorno comprobado: NDK **30.0.16248370 (r30)**, LLVM/Clang 21.0.0 y su
`libclang.dll` incluido. ABI `arm64-v8a`, target Rust
`aarch64-linux-android`, mínimo de compilación **API 21**. Ejecutar en una
sesión dedicada de PowerShell, con un NDK sin espacios en la ruta, desde
la raíz del repositorio:

```powershell
# Asegurar primero que el target de Rust está instalado.
rustup target add aarch64-linux-android

# Ajustar ANDROID_NDK_HOME a la instalación de NDK 30.0.16248370.
$ndk = (Resolve-Path $env:ANDROID_NDK_HOME).Path.Replace('\','/')
$root = "$ndk/toolchains/llvm/prebuilt/windows-x86_64"
$targetApi = 'aarch64-linux-android21'
$resource = (& "$root/bin/clang.exe" -print-resource-dir).Trim()

$env:LIBCLANG_PATH = "$root/bin"
$env:CLANG_PATH = "$root/bin/clang.exe"
$env:BINDGEN_EXTRA_CLANG_ARGS = "--target=$targetApi --sysroot=$root/sysroot -resource-dir=$resource"
$env:CC_aarch64_linux_android = "$root/bin/clang.exe"
$env:AR_aarch64_linux_android = "$root/bin/llvm-ar.exe"
$env:CFLAGS_aarch64_linux_android = "--target=$targetApi --sysroot=$root/sysroot"
$env:CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER = "$root/bin/clang.exe"
$env:CARGO_TARGET_AARCH64_LINUX_ANDROID_RUSTFLAGS = "-C link-arg=--target=$targetApi -C link-arg=--sysroot=$root/sysroot"
cargo build --release --locked --target aarch64-linux-android
if ($LASTEXITCODE) { throw 'Android build failed' }

$elf = 'target/aarch64-linux-android/release/ciacco-ytm-bridge'
& "$root/bin/llvm-readelf.exe" -h -l -d -n $elf
Get-FileHash -LiteralPath $elf -Algorithm SHA256
```

Si `CARGO_TARGET_DIR` está configurado, el artefacto se genera bajo esa ruta.
Los valores anteriores solo afectan a la sesión y al target cruzado; no se
añade ningún linker global ni se modifica la configuración de escritorio.

### Diferencia concreta respecto de NDK anteriores

El primer build de referencia de Ola 4 llegó a la generación de bindings
de `rquickjs-sys 0.9.0` y falló con:

```text
sys/cdefs.h:365:2: error: Unversioned target triples are not supported!
```

NDK r30 exige un triple versionado para Bindgen. Definir manualmente
`__ANDROID_API__=21` con el triple sin versión no es suficiente: falta
`__ANDROID_MIN_SDK_VERSION__`. El argumento
`--target=aarch64-linux-android21` permite a Clang definir ambos macros de
forma consistente. Se conserva el feature Android de Bindgen y no se
modifican las dependencias ni el lockfile. Las flags de C y del linker
también usan el mismo API; la ABI no se deduce de la arquitectura Windows
del equipo que compila.

### Evidencia del enlace

Referencia `6ae1a45`, fuente limpia extraída mediante `git archive` en un
directorio temporal (no worktree). Primero fallo de Bindgen (exit 101,
68,34 s); con triple explícito, compilación + enlace Release (exit 0,
132,44 s en el reintento con dependencias parciales en caché).
Inspección del ELF: clase ELF64 little-endian, máquina AArch64, tipo
ET_DYN ejecutable con intérprete `/system/bin/linker64`, nota de Android
API 21 / NDK r30 / 16248370; alineación de todos los segmentos LOAD
0x4000 (16 KiB). DT_NEEDED: únicamente `libdl.so`, `libm.so`, `libc.so`.
Sin RPATH / RUNPATH. Tamaño 13.198.168 bytes; SHA-256
`973e3c7836633ae918d5e0fd462a87e3bc1cd7d65a4d5040923a75ba51764116`.

Candidato final de Ola 4 (árbol integrado sobre `6ae1a45`):
`cargo build --release --locked --target aarch64-linux-android` exit 0,
**55,86 s** con dependencias en caché. Inspección
`llvm-readelf -h -l -d -n` exit 0: ELF64 little-endian AArch64 ET_DYN con
intérprete `/system/bin/linker64`, nota Android API 21 / r30 / 16248370,
todos los segmentos LOAD alineados a 0x4000 (16 KiB), DT_NEEDED únicamente
`libdl.so`, `libm.so` y `libc.so`; sin RPATH ni RUNPATH.
**13.526.952 bytes**, SHA-256
`0960def41367790dc0f680334b5c8a40aa58b0f9c45f1a28178255a9391c3b3c`.
Diferencia frente al baseline enlazado: +328.784 bytes (+2,49 %).
`git diff --exit-code -- Cargo.toml Cargo.lock` exit 0.
El ejecutable permanece como resultado local de Cargo en
`target/aarch64-linux-android/release/ciacco-ytm-bridge`, no publicado.

## Ola 5: verificación de enlace del candidato

Candidato integrado sobre `bc0d7c9` (sin commits de la ola):
`cargo build --release --locked --target aarch64-linux-android` con el
mismo NDK **30.0.16248370** y API 21: exit **0**, 62,86 s con dependencias
en caché. `llvm-readelf -h -l -d -n` exit 0; ELF64 little-endian AArch64
PIE con intérprete `/system/bin/linker64`; nota Android API 21 / r30 /
16248370; los tres segmentos LOAD conservan alineación 0x4000 (16 KiB).
DT_NEEDED: solo `libdl.so`, `libm.so`, `libc.so`; BIND_NOW, sin RPATH
ni RUNPATH.

Tamaño **13.526.296 bytes** (656 bytes menos frente al binario de Ola 4).
SHA-256:
`bf6838dee4307a223ef620930fa699873e231e7c63f6888f607e587d3c8752e4`.
`git diff --exit-code -- Cargo.toml Cargo.lock` exit 0; no cambios de
dependencias. No publicado ni ejecutado en dispositivo físico.

## Contrato de arranque seguro

En Android y Android TV, el integrador debe proporcionar un directorio
**privado de la aplicación**, escribible y persistente, con los siguientes
valores de entorno. Son parámetros del proceso, no una configuración
para abrir el servicio a toda la red.

| Variable | Valor sugerido |
|---|---|
| `CIACCO_PLUGIN_DATA_DIR` | ruta privada de datos del servicio, distinta por perfil |
| `CIACCO_PLUGIN_TOKEN_DIR` | raíz privada de credenciales de plugins, distinta por perfil |
| `YTM_BRIDGE_BIND` | `127.0.0.1:47910` o `[::1]:47910`; el puerto puede ser 0 |
| `YTM_BRIDGE_DISABLE_YT_DLP` | `1` si no hay helper nativo verificado empaquetado |

El override `YTM_BRIDGE_CACHE_DIR` señala directamente la caché/sesión;
`YTM_BRIDGE_TOKEN_DIR` señala el directorio **del plugin** para sus
credenciales. Por defecto el host usa la raíz más `yt-music/sidecar.json`
para la credencial de gestión; nunca debe compartirse entre perfiles.
No usar almacenamiento externo compartido para estos directorios ni
registrar la credencial en logs. No invocar procesos auxiliares
descargados sin verificación. El bridge acepta el comando `serve` (o
sin argumentos), y el host debe supervisar su ciclo de vida y esperar
`GET /v1/health` antes de operar. Si se usa un puerto 0, usar el origen
loopback publicado efectivamente en sidecar.json; no asumir 47910.

La ruta de binario requiere empaquetado adecuado para la ABI instalada y
permisos del sistema: un archivo copiado a un directorio de datos no
garantiza que Android permita ejecutarlo (restricciones de ejecución,
sandbox y SELinux, diferentes según el target SDK y el dispositivo).
No se ha instalado un APK ni se ha implementado aquí el lanzamiento
Android/TV. El host deberá aportar los permisos de Internet y permitir
el HTTP local de acuerdo con sus reglas de seguridad; loopback solo
alcanza al servicio del **mismo dispositivo**.

### Acceso desde LAN

El bridge no acepta bind de IP pública, privada LAN o comodín. No se debe
desactivar esa validación ni exponer su puerto HTTP directamente (también
hay rutas loopback de diagnóstico/arte públicas). Si se necesita operar
desde otra máquina/TV, el servicio sigue escuchando únicamente en
loopback y se interpone un túnel/proxy autenticado, cifrado TLS y con
ACL explícita para todas las rutas. La autenticación de ese túnel y la
credencial Bearer de gestión del bridge son controles distintos; no
transportar ninguno en URLs ni en texto plano. Un host que no tenga
soporte certificado para tal transporte no debe considerar ese caso
disponible ni hacer fallback a HTTP LAN.

## Alcance de verificación

El ELF enlazado permite comprobar arquitectura, intérprete, nivel API
anotado, dependencias y alineación. No acredita ejecución física, permisos
de SELinux, compatibilidad de helpers, funcionamiento de red, reproducción
ni empaquetado Android/TV. Esas comprobaciones requieren el integrador y
un dispositivo de prueba. El manifiesto de distribución sigue declarando
sus artefactos publicados, no este archivo local de target.
