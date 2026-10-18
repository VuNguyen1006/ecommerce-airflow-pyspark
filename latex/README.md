# LaTeX project report

`main.tex` is the source for the conceptual, architectural, implementation,
and execution report. Build it from this directory so relative paths under
`figures/` and `../docs/evidence/` resolve correctly.

## Requirements

Install a LaTeX distribution that provides `latexmk` and `pdflatex`, such as
MiKTeX on Windows or TeX Live on Linux. The report uses only packages listed in
the preamble of `main.tex`.

## Build

```powershell
cd latex
latexmk -pdf -interaction=nonstopmode -halt-on-error `
  -jobname=Big_Data___G4___Report main.tex
```

Run the command again after changing cross-references if the build tool does
not automatically perform enough passes. To remove intermediate files:

```powershell
latexmk -c -jobname=Big_Data___G4___Report main.tex
```

The command produces `Big_Data___G4___Report.pdf`. Inspect the title page,
table of contents, tables, code listings, references, and every figure before
committing a release PDF. Do not publish a PDF generated from an older version
of `main.tex`.

## Evidence and source of truth

- Runtime evidence: `../docs/evidence/` and `../logs/runtime-validation/`.
- Project design: `../docs/REPORT.md`.
- Setup and reproducibility: `../docs/SETUP.md`.
- Operations: `../docs/RUNBOOK.md`.
- Detailed code call chain: `../DES.md`.

If documentation and implementation disagree, update the report from the
versioned code and recorded evidence rather than copying stale configuration.
