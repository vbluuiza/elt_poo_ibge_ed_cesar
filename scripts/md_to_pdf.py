"""
Gera `docs/DETALHAMENTO.pdf` a partir de `docs/DETALHAMENTO.md`.

Converte o Markdown em HTML (com CSS de impressão A4) e imprime o resultado em
PDF com o Chrome em modo headless, que já vem instalado no macOS/Windows e não
exige LaTeX nem bibliotecas de sistema.

Rodar: `uv run python scripts/md_to_pdf.py`
"""

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import markdown

ROOT_DIR = Path(__file__).resolve().parent.parent
DOCS_DIR = ROOT_DIR / "docs"
ENTRADA = DOCS_DIR / "DETALHAMENTO.md"
SAIDA = DOCS_DIR / "DETALHAMENTO.pdf"

# Caminhos onde o Chrome costuma estar, por sistema operacional
NAVEGADORES = [
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Brave Browser.app/Contents/MacOS/Brave Browser",
    "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
    "C:/Program Files/Google/Chrome/Application/chrome.exe",
    "google-chrome",
    "chromium",
]

CSS = """
@page { size: A4; margin: 18mm 16mm; }
* { box-sizing: border-box; }
body {
  font-family: -apple-system, "Segoe UI", Helvetica, Arial, sans-serif;
  font-size: 10.5pt; line-height: 1.55; color: #1f2430; margin: 0;
}
h1 { font-size: 20pt; color: #243b59; border-bottom: 3px solid #2A9D8F;
     padding-bottom: 6px; margin: 0 0 4px; }
h2 { font-size: 14pt; color: #243b59; margin: 22px 0 8px;
     border-bottom: 1px solid #d7dde6; padding-bottom: 4px; page-break-after: avoid; }
h3 { font-size: 11.5pt; color: #2A9D8F; margin: 16px 0 6px; page-break-after: avoid; }
p, li { orphans: 2; widows: 2; }
table { width: 100%; border-collapse: collapse; margin: 10px 0 14px;
        font-size: 9pt; page-break-inside: avoid; }
th { background: #eef2f7; color: #243b59; text-align: left; }
th, td { border: 1px solid #ccd4de; padding: 5px 7px; vertical-align: top; }
code { font-family: "SF Mono", Menlo, Consolas, monospace; font-size: 8.8pt;
       background: #f2f4f8; padding: 1px 4px; border-radius: 3px; }
pre { background: #f7f9fb; border: 1px solid #dde3ea; border-left: 3px solid #4C5B7A;
      padding: 9px 11px; border-radius: 4px; overflow-x: hidden;
      page-break-inside: avoid; }
pre code { background: none; padding: 0; font-size: 7.5pt; line-height: 1.4;
           white-space: pre-wrap; word-break: break-word; }
blockquote { border-left: 3px solid #E76F51; background: #fdf4f1; margin: 12px 0;
             padding: 7px 13px; color: #5c3a30; }
img { max-width: 100%; border: 1px solid #ccd4de; border-radius: 4px;
      margin: 8px 0; page-break-inside: avoid; }
hr { border: none; border-top: 1px solid #d7dde6; margin: 20px 0; }
a { color: #2a6f97; text-decoration: none; word-break: break-word; }
ul, ol { padding-left: 20px; }
li { margin: 2px 0; }
h2 + hr, hr + h2 { page-break-before: auto; }
"""


def achar_navegador() -> str:
    """Devolve o caminho do primeiro navegador baseado em Chromium encontrado."""
    for caminho in NAVEGADORES:
        if Path(caminho).exists():
            return caminho
        encontrado = shutil.which(caminho)
        if encontrado:
            return encontrado
    raise RuntimeError(
        "Nenhum navegador Chromium encontrado para imprimir o PDF. "
        "Instale o Google Chrome ou gere o PDF manualmente a partir do HTML."
    )


def montar_html(texto_md: str) -> str:
    """
    Converte o Markdown do detalhamento em um HTML completo, com o CSS de
    impressão embutido.

    Atributos:
        texto_md: conteúdo do arquivo Markdown
    """
    corpo = markdown.markdown(
        texto_md,
        extensions=["tables", "fenced_code", "toc", "sane_lists", "attr_list"],
    )
    return (
        "<!doctype html><html lang='pt-BR'><head><meta charset='utf-8'>"
        "<title>Detalhamento do projeto — ETL PNAD Contínua</title>"
        f"<style>{CSS}</style></head><body>{corpo}</body></html>"
    )


def gerar_pdf(html: str, destino: Path) -> None:
    """
    Imprime o HTML em PDF com o Chrome headless.

    O HTML temporário é gravado em `docs/`, e não na pasta de temporários do
    sistema, para que os caminhos relativos das imagens (`dashboard-*.png`)
    continuem funcionando.

    Atributos:
        html: documento HTML completo
        destino: caminho do PDF de saída
    """
    navegador = achar_navegador()
    with tempfile.NamedTemporaryFile(
        "w", suffix=".html", dir=destino.parent, encoding="utf-8", delete=False
    ) as arquivo:
        arquivo.write(html)
        html_path = Path(arquivo.name)

    try:
        subprocess.run(
            [
                navegador,
                "--headless",
                "--disable-gpu",
                "--no-pdf-header-footer",
                "--virtual-time-budget=10000",
                f"--print-to-pdf={destino}",
                html_path.as_uri(),
            ],
            check=True,
            capture_output=True,
            timeout=180,
        )
    finally:
        html_path.unlink(missing_ok=True)


def main() -> None:
    """Lê o Markdown, monta o HTML e grava o PDF em `docs/`."""
    if not ENTRADA.exists():
        sys.exit(f"Arquivo não encontrado: {ENTRADA}")

    gerar_pdf(montar_html(ENTRADA.read_text(encoding="utf-8")), SAIDA)
    tamanho = SAIDA.stat().st_size / 1024
    print(f"PDF gerado: {SAIDA.relative_to(ROOT_DIR)} ({tamanho:.0f} KB)")


if __name__ == "__main__":
    main()
