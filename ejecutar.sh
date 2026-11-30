#!/usr/bin/env bash
# Ejecuta el notebook completo (guarda las salidas en el mismo archivo) y genera la entrega en PDF.
# Prepara la carpeta invoices/ desde datos/invoices.zip al arrancar (lo hace el propio notebook).
set -euo pipefail
cd "$(dirname "$0")"
source env.sh
NB=notebooks/practica_facturas_streaming.ipynb

.venv/bin/python -m nbconvert --to notebook --execute --inplace \
  --ExecutePreprocessor.timeout=900 "$NB"

# Quita los avisos de arranque de la JVM (stderr) para que no ensucien el notebook
.venv/bin/python - "$NB" <<'PY'
import json, sys
ruta = sys.argv[1]
nb = json.load(open(ruta, encoding="utf-8"))
for celda in nb["cells"]:
    if celda["cell_type"] == "code":
        celda["outputs"] = [o for o in celda["outputs"] if o.get("name") != "stderr"]
json.dump(nb, open(ruta, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
PY

.venv/bin/python -m nbconvert --to html "$NB" --output-dir entrega --output Practica_Streaming_Facturas_Kevin_Aguilar
# HTML -> PDF con Firefox headless (no requiere LaTeX ni Chromium)
python3 herramientas/html_a_pdf.py entrega/Practica_Streaming_Facturas_Kevin_Aguilar.html entrega/Practica_Streaming_Facturas_Kevin_Aguilar.pdf
rm entrega/Practica_Streaming_Facturas_Kevin_Aguilar.html
echo "Listo: $NB ejecutado y entrega/Practica_Streaming_Facturas_Kevin_Aguilar.pdf generado."
