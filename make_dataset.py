"""Generate a varied, synthetic 500 MB word-count benchmark dataset."""
from pathlib import Path

TARGET_BYTES = 500_000_000
OUTPUT = Path(__file__).resolve().parent / "data" / "wordcount_varied_500mb.txt"


def vocabulary():
    common = [
        "cloud", "data", "server", "worker", "node", "map", "reduce", "text",
        "word", "count", "network", "file", "process", "system", "project",
        "storage", "compute", "parallel", "result", "task",
    ]
    onsets = ["b", "br", "cl", "cr", "d", "dr", "f", "fl", "gr", "k",
              "m", "n", "p", "pr", "r", "s", "st", "t", "tr", "v"]
    vowels = ["a", "e", "i", "o", "u", "ai", "ea", "io", "ou", "ee"]
    codas = ["b", "d", "f", "g", "k", "l", "m", "n", "p", "r", "s",
             "t", "v", "x", "z", "nd", "nt", "rd", "st", "th"]
    starts = ["a", "be", "ca", "de", "el", "fi", "go", "ha", "in", "jo",
              "ka", "lu", "mi", "no", "or", "pa", "qui", "ra", "sa", "to"]
    endings = ["a", "e", "i", "o", "u", "ae", "ai", "ea", "ie", "ou"]

    words = []
    for onset in onsets:
        for vowel in vowels:
            for coda in codas:
                for start in starts:
                    for ending in endings:
                        words.append(f"{onset}{vowel}{coda}{start}{ending}{len(words):06d}")
                        if len(words) == 100_000:
                            return common, words
    return common, words


def main():
    common, generated = vocabulary()
    weighted = []
    for index, word in enumerate(common):
        weighted.extend([word] * (700 - index * 25))
    for index, word in enumerate(generated):
        weighted.extend([word] * (1 + ((index * 37) % 5)))

    block = (" ".join(weighted) + "\n").encode("ascii")
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    repetitions = TARGET_BYTES // len(block) + 1
    with OUTPUT.open("wb") as dataset:
        batch = block * 8
        full_batches, remaining = divmod(repetitions, 8)
        for _ in range(full_batches):
            dataset.write(batch)
        if remaining:
            dataset.write(block * remaining)

    print(f"Created {OUTPUT}")
    print(f"Size: {OUTPUT.stat().st_size:,} bytes")
    print(f"Distinct words: {len(set(common + generated)):,}")


if __name__ == "__main__":
    main()
