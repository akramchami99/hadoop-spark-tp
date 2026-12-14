"""Exécuter le notebook et enregistrer toutes les sorties, y compris les graphiques."""
import argparse
from pathlib import Path
import nbformat
from nbclient import NotebookClient

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--notebook", default="/work/notebooks/exercice_livraisons.ipynb")
parser.add_argument("--timeout", type=int, default=1800, help="Délai maximal par cellule en secondes")
args = parser.parse_args()
path = Path(args.notebook)
nb = nbformat.read(path, as_version=4)
client = NotebookClient(nb, timeout=args.timeout, kernel_name="python3", resources={"metadata": {"path": "/work"}})
def started(cell, cell_index, **kwargs):
    print(f"START cellule {cell_index}", flush=True)

def executed(cell, cell_index, **kwargs):
    nbformat.write(nb, path)
    print(f"DONE cellule {cell_index}", flush=True)

client.on_cell_start = started
client.on_cell_executed = executed
try:
    client.execute()
finally:
    # Conserver les sorties déjà obtenues même si une cellule échoue.
    nbformat.write(nb, path)
