# Feedback · Proyecto Final Andina Retail

**Estudiante:** Gabriela Ramos (gramos)
**Usuario de GitHub:** `gabyrramos`
**Repo:** gabyrramos/azure-data-engineer-andina
**Extensión:** E1
**Nota final:** **98 / 100** (revisión actualizada; la anterior fue 50 / 100)

| Criterio | Puntaje | Máximo |
|---|---|---|
| Repo y entrega | 10 | 10 |
| Ingesta con ADF | 15 | 15 |
| Orquestación observable | 15 | 15 |
| Bronce, plata, oro (UC) | 15 | 15 |
| Números de control | 15 | 15 |
| Seguridad y secretos | 10 | 10 |
| Extensión propia | 15 | 15 |
| Decisiones y defensa | 3 | 5 |
| **TOTAL** | **98** | **100** |

---

## Lo que hiciste bien

Gabriela, revisé los commits que subiste el 26 de noviembre y siguieron cada punto del feedback anterior. El trabajo está hecho y se ve. Pasaste de una muestra de 47 filas a la plataforma completa a escala 1:1.000.

- **Repo y entrega:** ahora están las siete piezas: README con nombres reales, `adf/`, `notebooks/`, `databricks/`, `evidencia.md`, `DECISIONES.md` y la captura de *Cost analysis* del grupo de recursos (2,18 USD, con el desglose por servicio). Que el repo sea público no resta.
- **Ingesta con ADF:** ahora sí se puede revisar el diseño. `lk_tablas` descubre las tablas con `INFORMATION_SCHEMA` (mejor que listarlas a mano), `ForEach` con `cp_tabla` y `av_tabla`, un solo par de datasets parametrizados y un linked service del SQL con `servidor` y `base` como parámetros. La contraseña es una referencia a Key Vault, sin valor. Agregaste además user properties (`tabla`, `fecha`, `destino`) con su captura.
- **Orquestación:** el maestro `sv_fecha → ep_ingesta → job_andina → sv_resultado` está en Succeeded (340 s). El trigger `tg_pede_andina_0130` queda detenido y **explicas por qué** en `DECISIONES.md`, con el costo en créditos. También documentas la pausa del job horario y cómo lo probaste a mano.
- **Bronce, plata, oro:** 15 / 12 / 9 en `pede_dev` (las 12 y 9 incluyen lo de S06 que conservaste a propósito, y lo explicas), notebooks versionados y el job de tres tareas con las tres en Succeeded.
- **Números de control:** los siete salen exactos: 1.425 · 5.339.767,44 · 1.003.274,99 · 75 · 137 · 333 · 34.530 de 35.043. Los dejaste en tabla y con la consulta en pantalla. Lo que antes era procedimiento correcto a escala equivocada ahora está en la escala del caso.
- **Seguridad:** secret scope `kv-pede-gramos` demostrado con captura (solo el nombre del secreto, ningún valor), identidades administradas con sus roles y, lo mejor, el incidente de ADF contra Databricks: el rol Contributor no bastó, y lo resolviste con un service principal que tiene solo `workspace-access` y `CAN_MANAGE_RUN` sobre el job diario. Eso es mínimo privilegio explicado con un error real. Cero secretos en el repo; reemplazaste el ID de suscripción por `<SUBSCRIPTION_ID>`.
- **Extensión propia:** `gold.rendimiento_tiendas` está en el código (sección 8b de `e4_03_oro.py`), con ranking, porcentaje y acumulado tipo Pareto, y dos `assert` que hacen fallar el job si el amarre (1.003.274,99) o el 100 % no cierran. Tiene la consulta, la captura y la lectura del resultado: la facturación está repartida entre 38 tiendas, no concentrada.
- **Decisiones:** diez decisiones, cada una con su motivo, y varias nacen de un error o de una prueba: serverless con autopausa y reintentos, el horario del job en pausa, la escala 1:1.000. Eso es lo que se pedía.

---

## Para llevarlo al siguiente nivel

Quedan 2 puntos, que corresponden a la defensa en vivo del criterio 8: explicar de viva voz por qué tomaste esas decisiones y qué cambiarías.

Detalles menores que no restan:

- Tu repo conserva `adf/triggers-tr_diario_0130.json` y `adf/linkedservices-ls_pede_sql.json` de etapas anteriores junto a los vigentes. Pasa lo mismo con el Contributor de ADF sobre el workspace de Databricks: lo justificas, pero vale la pena revisar si hoy el service principal solo ya alcanza y quitarlo.
- El `fecha` por defecto de los pipelines y del job (`2026-11-18`) es de otra corrida; el trigger y el maestro lo reemplazan, pero conviene dejar un valor neutro.

---

## Mensaje final

Gabriela, este es un proyecto distinto al que revisé la primera vez: documentas los errores que te tocaron resolver, no solo los resultados limpios. Tu criterio sobre el costo, los secretos y los permisos es el de alguien que ya opera plataformas. Sigue con ese hábito de dejar escrito el porqué.

---

## Rúbrica aplicada

| # | Criterio | Pts | Qué se evalúa |
|---|---|---|---|
| 1 | Repo y entrega | 10 | Repo con docente invitado; README con nombres reales de recursos; `adf/`, `notebooks/`, `evidencia.md`, `DECISIONES.md`; captura de costo |
| 2 | Ingesta con ADF | 15 | `Lookup → ForEach → Copy + Append`; datasets SQL/CSV parametrizados; linked service del SQL parametrizado; `bronze/pedidos_ingesta/<fecha>/` con 5 tablas |
| 3 | Orquestación observable | 15 | Maestro `SetVar → Execute → Databricks Job → SetVar`; trigger 01:30 Lima con motivo; Monitor en Succeeded con user properties; annotations |
| 4 | Bronce, plata, oro (UC) | 15 | 15 bronce, 11 plata, 8 oro en `pede_dev`; notebooks en el repo; encadenados en el job diario con run Succeeded |
| 5 | Números de control | 15 | 1.425 pagados · 5.339.767,44 · 1.003.274,99 · 75 sin pago · 137/140 facturas · 333 checkout · 34.530 de 35.043 eventos |
| 6 | Seguridad y secretos | 10 | Contraseña solo en KV; LS con referencia; secret scope por KV; MSI con roles mínimos; ningún secreto en commits |
| 7 | Extensión propia | 15 | Funciona, código en el repo y prueba concreta en `evidencia.md` |
| 8 | Decisiones y defensa | 5 | Decisiones propias documentadas en `DECISIONES.md` |

---

*Revisión de proyecto final · P.E. Data Engineer · Azure (DSRP)*
