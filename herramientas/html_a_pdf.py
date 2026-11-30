"""Convierte un HTML (el notebook exportado) a PDF con Firefox headless vía geckodriver.

Usa el comando de impresión de WebDriver (POST /session/{id}/print), así que no necesita LaTeX
ni Chromium: solo Firefox y geckodriver, que vienen con el snap de Firefox en Ubuntu.

    python herramientas/html_a_pdf.py entrega/notebook.html entrega/notebook.pdf
"""

import base64
import json
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path


def puerto_libre():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def llamar(base, metodo, ruta, cuerpo=None):
    datos = json.dumps(cuerpo).encode() if cuerpo is not None else None
    req = urllib.request.Request(base + ruta, data=datos, method=metodo,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=180) as r:
        return json.loads(r.read())["value"]


def html_a_pdf(html, pdf):
    html, pdf = Path(html).resolve(), Path(pdf).resolve()
    puerto = puerto_libre()
    driver = subprocess.Popen(["geckodriver", "--port", str(puerto)],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    base = f"http://127.0.0.1:{puerto}"
    try:
        for _ in range(50):
            try:
                llamar(base, "GET", "/status")
                break
            except OSError:
                time.sleep(0.2)
        sesion = llamar(base, "POST", "/session", {"capabilities": {"alwaysMatch": {
            "browserName": "firefox", "moz:firefoxOptions": {"args": ["-headless"]}}}})["sessionId"]
        try:
            llamar(base, "POST", f"/session/{sesion}/url", {"url": html.as_uri()})
            # en papel no hay scroll horizontal: el código y las salidas largas saltan de línea
            llamar(base, "POST", f"/session/{sesion}/execute/sync", {"args": [], "script": """
                const s = document.createElement('style');
                s.textContent = 'pre, .jp-OutputArea-output pre, .highlight pre {'
                  + 'white-space: pre-wrap !important; overflow-wrap: anywhere; }';
                document.head.appendChild(s);"""})
            time.sleep(1)  # deja terminar de dibujar fórmulas y tablas
            b64 = llamar(base, "POST", f"/session/{sesion}/print", {
                "background": True, "shrinkToFit": True,
                "page": {"width": 21.59, "height": 27.94},          # carta
                "margin": {"top": 1.5, "bottom": 1.5, "left": 1.2, "right": 1.2},
            })
            pdf.write_bytes(base64.b64decode(b64))
        finally:
            llamar(base, "DELETE", f"/session/{sesion}")
    finally:
        driver.terminate()
    print(f"PDF generado: {pdf} ({pdf.stat().st_size / 1024:,.0f} KB)")


if __name__ == "__main__":
    html_a_pdf(sys.argv[1], sys.argv[2])
