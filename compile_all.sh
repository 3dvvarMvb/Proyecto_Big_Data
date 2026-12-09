#!/usr/bin/env bash
# Script para compilar los documentos LaTeX del proyecto Big Data FWI Chile
# Uso: ./compile_all.sh [--paper-only]
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PAPER_ONLY="${1:-}"

compile_tex() {
    local tex_file="$1"
    # Ejecutar doble pasada en TeX Live estandar para resolver \cite y \ref;
    # si pdflatex es un wrapper de tectonic (que ya hace multiples pasadas), basta una llamada.
    if pdflatex --version 2>&1 | grep -qi "tectonic"; then
        pdflatex "$tex_file"
    else
        pdflatex -interaction=nonstopmode "$tex_file"
        pdflatex -interaction=nonstopmode "$tex_file"
    fi
}

if [[ "$PAPER_ONLY" != "--paper-only" ]]; then
    echo "=== 1. Compilando Propuesta de Proyecto (Hito 1) ==="
    cd "$PROJECT_ROOT/Propuesta"
    compile_tex propuesta_proyecto_fwi_bigdata.tex

    echo ""
    echo "=== 2. Compilando Presentación Beamer y Guion de Exposición ==="
    cd "$PROJECT_ROOT/Presentaciones"
    compile_tex slides_presentacion_fwi.tex
    compile_tex guion_problema_presentacion.tex

    echo ""
    echo "=== 3. Compilando Paper Estado del Arte y Solución (Hito 2 - IEEE) ==="
    cd "$PROJECT_ROOT/Estado_del_arte_y_Solucion"
    compile_tex state_of_the_art_solution_ieee.tex
fi

echo ""
echo "=== 4. Compilando Paper Final Completo (Hito 6 - IEEE) ==="
cd "$PROJECT_ROOT/Paper_Final"
compile_tex paper_final.tex

echo ""
echo "=== 5. Limpiando archivos auxiliares ==="
cd "$PROJECT_ROOT"
find . -type f \( -name "*.aux" -o -name "*.log" -o -name "*.out" -o -name "*.nav" -o -name "*.snm" -o -name "*.toc" -o -name "*.vrb" \) -delete

echo ""
echo "¡Listo! PDFs disponibles:"
find "$PROJECT_ROOT" -type f -name "*.pdf" | sort -u | while read -r pdf; do
    echo "  - $(basename "$pdf") (${pdf#$PROJECT_ROOT/})"
done
