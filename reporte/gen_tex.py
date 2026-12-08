"""Genera reporte/main.tex a partir de los scripts y de capturas/*.txt (salidas reales de la ejecucion)."""
import os, re
RAIZ = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
REPO = "https://github.com/christopherianmartinezolmedo/kafka"

def leer(ruta):
    with open(os.path.join(RAIZ, ruta), encoding="utf8", errors="replace") as f:
        return f.read()

def limpia(t, cabeza=None, cola=None):
    t = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", t).replace("\r", "")
    t = t.split("Traceback (most recent call last)")[0]          # corta el KeyboardInterrupt del Ctrl+C automatico
    t = re.sub(r"[^\x00-\u024F\u2000-\u206F]", "", t)       # quita emojis que LaTeX no soporta
    l = [x.rstrip() for x in t.split("\n")]
    l = [x for x in l if "WARN" not in x and "Setting default log" not in x and "log4j" not in x and "sc.setLogLevel" not in x]
    if cabeza and cola and len(l) > cabeza + cola:
        l = l[:cabeza] + [f"   [... {len(l) - cabeza - cola} lineas omitidas ...]"] + l[-cola:]
    return "\n".join(l).strip()

def ver(txt, fs="scriptsize"):
    return "\\begin{Verbatim}[fontsize=\\%s,breaklines=true,frame=single]\n%s\n\\end{Verbatim}\n" % (fs, txt)

def cod(ruta):
    t = re.sub(r"[^\x00-\u024F\u2000-\u206F]", "", leer(ruta))
    return "\\textbf{Codigo} (\\texttt{%s}):\n" % ruta.replace("_", "\\_") + ver(t.strip(), "tiny")

def cap(archivo, titulo, cabeza=14, cola=10):
    ruta = os.path.join(RAIZ, "capturas", archivo + ".txt")
    t = limpia(open(ruta, encoding="utf8", errors="replace").read(), cabeza, cola) if os.path.exists(ruta) else "(sin captura)"
    titulo = re.sub(r"(?<!\\)_", r"\\_", titulo)
    return "\\textbf{Captura: %s}\n" % titulo + ver(t)

def img(archivo, titulo):
    ruta = os.path.join(RAIZ, "capturas", archivo)
    if not os.path.exists(ruta):
        return ""
    return "\\begin{figure}[H]\\centering\\includegraphics[width=\\textwidth]{../capturas/%s}\\caption{%s}\\end{figure}\n" % (archivo, titulo)

def ultimo_batch(archivo, n=1):
    ruta = os.path.join(RAIZ, "capturas", archivo + ".txt")
    if not os.path.exists(ruta):
        return "(sin captura)"
    t = limpia(open(ruta, encoding="utf8", errors="replace").read())
    partes = re.split(r"(?=^-{20,}\nBatch: )", t, flags=re.M)
    partes = [p for p in partes if "Batch:" in p and len([x for x in p.strip().split("\n") if x.startswith("|")]) > 1]   # solo lotes con filas
    return "\n".join(partes[-n:]) if partes else t

portada = r"""\begin{titlepage}
\centering
{\Large Universidad Politécnica de Querétaro}\\
\vspace{0.5cm}
{\Large Ingenieria en Datos e Inteligencia Artificial}\\
\vspace{1cm}
\includegraphics[width=6cm]{UPQ-Logo.png}

\vspace{1cm}
{\huge \bfseries Apache Kafka}\\
{\Large Consumer groups, pipeline de topics y Spark Structured Streaming}\\
\vspace{1.5cm}

{\Large Materia: \\Manejo masivo de datos}
\vspace{1.5cm}

{\Large Grupo: \\IDIA 222}\\
\vspace{1.5cm}

{\Large Integrantes:}\\

{\Large Martínez Olmedo Christopher Ian}\\

\vspace{1cm}
{\Large Asesor:\\Javier Moya Moya}\\

\vspace{1.5cm}
{\Large Fecha: diciembre de 2026}
\end{titlepage}
"""

p = [open(os.path.join(RAIZ, "reporte", "preambulo.tex"), encoding="utf8").read(),
     "\\usepackage{url}\n\\begin{document}\n", portada]

p.append(r"""\chapter*{Repositorio}
\textbf{Repositorio de GitHub (p\'ublico):} \url{%s}

Alumno: Mart\'inez Olmedo Christopher Ian \quad Materia: Manejo masivo de datos \quad Grupo: IDIA 222

El repositorio contiene los scripts de la pr\'actica guiada y de las tres actividades, el \texttt{docker-compose.yml}
(Kafka en modo KRaft, MongoDB y un contenedor con Python y PySpark), los scripts para levantar la demo y un
\texttt{README.md} que explica qu\'e hace cada script.
\tableofcontents
\newpage
""" % REPO)

p.append(r"""\section{Entorno y arquitectura}
Se usa Kafka en modo \textbf{KRaft} (sin Zookeeper) con un \'unico broker (\texttt{kafka-broker-1}), MongoDB 7 y un contenedor
\texttt{kafka-app} con Python 3.11, \texttt{kafka-python-ng}, \texttt{pymongo} y PySpark 3.5.3 (con el conector
\texttt{spark-sql-kafka-0-10\_2.12:3.5.3} precargado). Todo se levanta con \texttt{./iniciar.sh}.

\begin{Verbatim}[fontsize=\footnotesize,frame=single]
[productor_sensor.py] -> telemetria-bruta -> [filtro_alertas.py] -> alertas-criticas
                                                                       |-> [consumidor_mongodb.py] -> MongoDB
                                                                       |-> [spark_conteo.py]   (UI :4045)
                                                                       '-> [spark_ventana.py]  (UI :4046)
\end{Verbatim}
""" + cod("docker-compose.yml"))

p.append(r"\section{Pr\'actica guiada: escalabilidad con Consumer Groups}" + "\n"
 "Topic \\texttt{votos-eurovision} con 3 particiones; el productor usa el usuario como \\emph{key} para que todos sus votos caigan en la misma partici\\'on. "
 "Se lanzan 3 consumidores del mismo grupo (\\texttt{grupo-escrutinio}): cada uno recibe una partici\\'on distinta.\n"
 + cap("guiada_topic", "descripcion del topic (3 particiones)", 20, 0)
 + cod("practica_guiada/productor_votos.py") + cod("practica_guiada/consumidor_votos.py")
 + cap("guiada_productor", "productor de votos con key", 8, 4)
 + cap("guiada_consumidor1", "consumidor 1", 8, 4) + cap("guiada_consumidor2", "consumidor 2", 8, 4) + cap("guiada_consumidor3", "consumidor 3", 8, 4)
 + "Se observa que cada consumidor atiende una partici\\'on distinta y que un mismo usuario (\\emph{key}) siempre llega al mismo consumidor.\n")

p.append(r"\section{Actividad 1: enriquecimiento de datos en vuelo}" + "\n"
 "El productor env\\'ia solo \\texttt{sensor\\_id} y \\texttt{temperatura} cada 2 s; el consumidor a\\~nade \\texttt{ubicacion}, \\texttt{responsable} y \\texttt{timestamp} y guarda en MongoDB (\\texttt{telemetria\\_enriquecida}).\n"
 + cod("actividad1/productor_iot.py") + cod("actividad1/consumidor_iot.py")
 + cap("act1_productor", "productor IoT", 6, 4) + cap("act1_consumidor", "consumidor IoT (enriquecido)", 6, 4)
 + cap("act1_mongo", "colecci\\'on MongoDB \\texttt{telemetria\\_enriquecida} (m\\'as de 10 documentos)", 80, 0))

p.append(r"\section{Actividad 2: pipeline de dos topics}" + "\n"
 "Tres componentes independientes: el productor publica en \\texttt{telemetria-bruta}; el filtro consume y produce, re-publicando en \\texttt{alertas-criticas} solo si la temperatura supera 30\\,\\textdegree{}C; el consumidor guarda ese topic en MongoDB (\\texttt{alertas\\_temperatura}).\n"
 + cod("actividad2/productor_sensor.py") + cod("actividad2/filtro_alertas.py") + cod("actividad2/consumidor_mongodb.py")
 + cap("act2_productor", "productor_sensor.py", 6, 4) + cap("act2_filtro", "filtro_alertas.py (alertas y descartados)", 10, 6)
 + cap("act2_consumidor_mongodb", "consumidor_mongodb.py", 6, 4)
 + cap("act2_mongo", "MongoDB: solo registros con temperatura > 30 (0 registros $\\leq$ 30)", 80, 0))

p.append(r"\section{Actividad 3: an\'alisis con Spark Structured Streaming}" + "\n"
 "Spark lee el topic \\texttt{alertas-criticas} con el conector de Kafka. \\texttt{spark\\_conteo.py} cuenta alertas por sensor (modo \\texttt{complete}, cada 5 s) y "
 "\\texttt{spark\\_ventana.py} calcula la temperatura media por sensor en una ventana de 30 s que se desliza cada 10 s, con \\emph{watermark} de 30 s (modo \\texttt{update}).\n"
 + cod("actividad3/spark_conteo.py") + cod("actividad3/spark_ventana.py")
 + "\\textbf{Captura: spark\\_conteo.py (tabla actualizada)}\n" + ver(ultimo_batch("act3_conteo", 1))
 + "\\textbf{Captura: spark\\_conteo.py (primer lote, para comparar el crecimiento)}\n" + ver(limpia("\n".join(re.split(r"(?=^-{20,}\nBatch: )", limpia(open(os.path.join(RAIZ,'capturas','act3_conteo.txt'),encoding='utf8',errors='replace').read()) if os.path.exists(os.path.join(RAIZ,'capturas','act3_conteo.txt')) else '', flags=re.M)[2:3])) or "(sin captura)")
 + "\\textbf{Captura: spark\\_ventana.py (tabla actualizada)}\n" + ver(ultimo_batch("act3_ventana", 2))
 + img("terminales.png", "Las 4 terminales de la demo funcionando en tiempo real (productor, filtro, spark\\_conteo y spark\\_ventana)"))

p.append(r"\section{Conclusiones}" + "\n"
 "Kafka desacopla productores y consumidores mediante topics: las particiones permiten paralelizar con consumer groups, "
 "la key garantiza el orden por usuario y el rebalanceo reparte la carga si un consumidor cae. El pipeline de dos topics "
 "muestra c\\'omo un servicio filtra y otro persiste sin conocerse, y Spark Structured Streaming a\\~nade an\\'alisis agregado y por ventanas "
 "de tiempo sobre el mismo flujo, con tolerancia a datos tard\\'ios mediante el \\emph{watermark}.\n")
p.append("\\end{document}\n")
open(os.path.join(RAIZ, "reporte", "main.tex"), "w", encoding="utf8").write("\n".join(p))
print("main.tex generado")
