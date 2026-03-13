import networkx as nx
import matplotlib.pyplot as plt

edges = [
    ("A","B"),
    ("A","C"),
    ("B","C"),
    ("B","D"),
    ("C","A"),
    ("D","C"),
    ("E","D"),
    ("E","B")
]

G = nx.DiGraph()
G.add_edges_from(edges)

pos = nx.spring_layout(G, seed=42)

plt.figure(figsize=(6,6))
nx.draw(
    G,
    pos,
    with_labels=True,
    node_size=2000,
    node_color="lightblue",
    arrowsize=20,
    font_size=12
)

plt.title("Grafo de enlaces del ejercicio PageRank")
plt.savefig("grafo_pagerank.png")
plt.show()