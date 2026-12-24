# Windows Release: banco sintético de Ola 2

El banco no inicia el sidecar de producción ni consulta un proveedor de música. Trabaja con copias temporales de `src`, Cargo y el manifiesto, sin worktrees, perfiles, cookies, credenciales ni canciones reales. La copia baseline se obtiene de `git archive`. La copia candidata refleja el árbol local. Se añade **el mismo módulo de prueba privado** a las dos copias y se compila en `Release`.

```powershell
.\bench\windows-release.ps1 -Baseline b8c4ede -Repetitions 3
# Comparación adicional del runtime Tokio por defecto con cuatro workers:
.\bench\windows-release.ps1 -Baseline b8c4ede -Repetitions 3 -WorkerTrial
```

El script reutiliza dependencias compiladas de `target/`; no debe ejecutarse al mismo tiempo que otros gates Cargo. Las versiones están bloqueadas con `--locked`. Retira solo el ajuste `strip = "symbols"` en la copia temporal del manifiesto, conservando el perfil de símbolos de baseline en ambas pruebas y separando este experimento de la reducción del tamaño distribuible. Los artefactos se guardan en una ruta nueva bajo `%TEMP%` (se puede indicar `-WorkDir` dentro de `%TEMP%`). En ejecuciones divididas, usa `-Variants baseline` y después `-Variants candidate` con el mismo `-WorkDir`. Al tener ambos ejecutables, `-SkipBuild -Variants baseline,candidate` vuelve a medir sin compilar. Los resultados JSON y logs se pueden inspeccionar antes de eliminar **solo** el directorio temporal creado para el banco. Cada proceso crea exclusivamente su propia carpeta aleatoria dentro de esa ruta, y solo elimina la carpeta que pudo crear.

## Escenarios y alcance

- `idle`, `afterCatalog`, `afterArtwork` y `afterRange`: bytes privados (`PrivateUsage`) y working set del proceso de prueba mediante `GetProcessMemoryInfo`. No son números de RAM del perfil real ni del servicio completo de producción.
- Home: seis estantes de 24 filas sintéticas y Search: 256 filas sintéticas. `ColdMs` mide primera publicación en caché y serialización local; `Warm` mide lectura de caché y serialización, no latencia HTTP de un proveedor. Las respuestas tienen tamaño fijo comprobado.
- Enriquecimiento: 256 elementos de catálogo con detalles precargados; se quitan campos de entrada para ejercitar el camino real de enriquecimiento con caché. Se comprueba antes de la medición que todos los detalles estén disponibles localmente.
- Artwork: se insertan 48 buffers de 1 MiB independientes y se exige que queden 32 MiB. Mide llenado y lecturas sin tráfico externo. Los bytes son datos sintéticos opacos, no imágenes ni audio descargados.
- Range: servidor HTTP loopback privado con patrón de bytes sintético. Se verifica equivalencia de bytes/rangos, primera tanda de ocho lectores simultáneos, tandas calientes de ocho y seeks fuera del prefijo. El contador del servidor permite distinguir hits cacheados y tráfico HTTP efectivo.
- `p50Ms` y `p95Ms` son percentiles dentro de cada proceso. Las comparaciones entre versiones usan la mediana de tres o más procesos independientes por escenario; el orden A/B alterna cada ronda. `workerMode` y `workers` distinguen la configuración y el número efectivo de workers.

El banco desactiva BotGuard en la copia del constructor de pruebas y bloquea todo el tráfico RustyPipe con un proxy loopback cerrado. El cliente HTTP de la prueba permite únicamente el origen HTTP exacto del servidor sintético (IP 127.0.0.1 y puerto efímero que acaba de reservar); los demás se dirigen al mismo proxy cerrado. No se usa para validar compatibilidad con servicios upstream reales ni para atribuir consumo de CPU instantáneo de un usuario. El tamaño de los `.exe` de producción y las pruebas de portabilidad deben registrarse aparte del binario de pruebas.

## Ola 5: reinicio persistente y warmup HTTP real

```powershell
.\bench\windows-wave5.ps1 -Baseline bc0d7c9 -Repetitions 3
```

El segundo banco utiliza el mismo mecanismo de copias privadas temporales y aislamiento de upstream, complejidad de ejecución separada del binario de producción. La referencia y el candidato conservan el mismo perfil Release de símbolos. Cada ronda lanza **dos procesos independientes por variante**:

1. `seed_public_disk`: 24 IDs públicos de artistas sintéticos y 24 IDs de letra. Se mide un miss frío real mediante `PublicDisk::get` (sin consultar proveedor), se insertan respuestas permitidas y se verifica el resultado de cada escritura por lectura ordenada. Como la escritura es best-effort y no devuelve estado de admisión, se registran verificaciones al primer intento, reintentos de escritura local (máximo ocho intentos por entrada) y población efectivamente confirmada; la latencia de write+verify incluye esos reintentos. Cada ficha contiene 16 canciones, 8 álbumes, 4 playlists, 6 artistas relacionados, biografía y registros de artwork de formato real pero contenido sintético. Las letras son frases de prueba, no canciones. Los indicadores de memoria del seed se guardan separados del proceso reiniciado.
2. `release_fixture`: abre el mismo directorio de datos de la ronda después de que termine el seed. Invoca las rutas HTTP reales de artista y letra en loopback para el corpus confirmado por el seed, comprueba JSON exacto y contabiliza hits/misses, latencia p50/p95 de aciertos y fallos por separado y PrivateUsage/WS. Renombra únicamente el directorio de metadatos del fixture antes de repetir las letras, para que una respuesta correcta demuestre hit de RAM y no reutilización del disco previo.

El segundo proceso también ejecuta 6 pares fríos/calientes en orden alternado por cada condición (loopback sin retraso y con `20 ms` de retraso artificial por solicitud al servidor upstream). Usa el POST real `/v1/streams/warmup` y el GET real `/v1/audio/{id}` con `Range: bytes=0-65535`; verifica 206, Content-Range, los 65.536 bytes exactos, warmup de 256 KiB, hits/bytes upstream y que **no se invoca el resolvedor real**. No hay calentamiento por reproducción de archivos: son bytes opacos sintéticos. La suma del coste de warmup más Range se reporta junto con la latencia de transición, para distinguir solapar trabajo de reducirlo.

Se alterna baseline/candidato al medir tres o más rondas en la misma sesión, se eliminan exclusivamente los directorios de fixture creados por el runner, y se conserva un JSON sin datos personales bajo `%TEMP%`. Se puede usar `-WorkDir` para reproducir el flujo; `-BuildOnly`, `-SkipBuild` y `-Variants baseline`/`candidate` permiten separar compilaciones del muestreo. No se deben ejecutar builds Cargo simultáneos durante las mediciones. Ninguna latencia de miss local, ni la demora artificial del servidor HTTP privado, representa una consulta a un proveedor real.
