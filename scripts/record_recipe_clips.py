"""Record the short clips the project page shows next to each task.

Each clip is the real interface, driven step by step, with the step written on
screen. Clips are silent, so they loop on the page and need no narration.
Start the interface first (`python -m streamlit run web/app.py`), then run:

    python scripts/record_recipe_clips.py --language en
    python scripts/record_recipe_clips.py --language pt

Each run writes `site/assets/clips/<task>.<en|pt-BR>.mp4` and a poster `.jpg`.
Requires Playwright with Chrome (`pip install playwright`) and ffmpeg.
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from playwright.sync_api import Locator, Page, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parent))
from capture_screenshots import Labels, choose, select_box  # noqa: E402

REPOSITORY = Path(__file__).resolve().parents[1]
OUTPUT = REPOSITORY / "site" / "assets" / "clips"
SUFFIX = {"en": "en", "pt": "pt-BR"}
VIEWPORT = {"width": 1280, "height": 720}
SETTLE_MS = 2600
READ_MS = 1700

OVERLAY = """
(() => {
  if (window.__tvOverlay) return;
  window.__tvOverlay = true;
  const style = document.createElement('style');
  style.textContent = `
    #tv-cap { position: fixed; left: 50%; bottom: 26px; transform: translateX(-50%);
      z-index: 2147483647; max-width: 1040px; padding: 14px 26px; border-radius: 12px;
      background: rgba(16, 35, 63, .94); color: #fff; font: 600 31px/1.3 Inter, system-ui, sans-serif;
      box-shadow: 0 10px 30px rgba(0,0,0,.25); transition: opacity .25s; pointer-events: none; }
    #tv-cap b { color: #8EC2FF; margin-right: 10px; }
    #tv-cursor { position: fixed; z-index: 2147483647; width: 34px; height: 34px; margin: -17px 0 0 -17px;
      border-radius: 50%; border: 3px solid #2867B2; background: rgba(40,103,178,.18);
      pointer-events: none; transition: transform .12s; left: -100px; top: -100px; }
    #tv-cursor.down { transform: scale(.7); background: rgba(40,103,178,.45); }`;
  const mount = () => {
    document.head.appendChild(style);
    const cap = document.createElement('div'); cap.id = 'tv-cap'; cap.style.opacity = 0;
    const cursor = document.createElement('div'); cursor.id = 'tv-cursor';
    document.body.append(cap, cursor);
    addEventListener('mousemove', e => { cursor.style.left = e.clientX + 'px'; cursor.style.top = e.clientY + 'px'; }, true);
    addEventListener('mousedown', () => cursor.classList.add('down'), true);
    addEventListener('mouseup', () => cursor.classList.remove('down'), true);
  };
  if (document.body) mount(); else addEventListener('DOMContentLoaded', mount);
  window.__tvCaption = (step, text) => {
    const cap = document.getElementById('tv-cap');
    cap.innerHTML = '';
    if (step) { const b = document.createElement('b'); b.textContent = step; cap.append(b); }
    cap.append(document.createTextNode(text));
    cap.style.opacity = text ? 1 : 0;
  };
})();
"""


@dataclass(frozen=True)
class Step:
    english: str
    portuguese: str


class Director:
    """Moves a visible cursor, writes the current step, then acts."""

    def __init__(self, page: Page, label: Labels) -> None:
        self.page = page
        self.label = label
        self.count = 0

    def say(self, step: Step) -> None:
        self.count += 1
        text = step.portuguese if self.label.language == "pt" else step.english
        self.page.evaluate("([n, t]) => window.__tvCaption(n, t)", [f"{self.count}.", text])
        self.page.wait_for_timeout(READ_MS)

    def point(self, target: Locator) -> None:
        target.scroll_into_view_if_needed()
        box = target.bounding_box()
        self.page.mouse.move(
            box["x"] + min(box["width"] / 2, 120), box["y"] + box["height"] / 2, steps=28
        )
        self.page.wait_for_timeout(350)

    def click(self, target: Locator) -> None:
        self.point(target)
        target.click()
        self.page.wait_for_timeout(SETTLE_MS)

    def type(self, target: Locator, text: str) -> None:
        self.point(target)
        target.click()
        target.press_sequentially(text, delay=90)
        target.press("Enter")
        self.page.wait_for_timeout(SETTLE_MS)

    def choose(self, box: Locator, option: str) -> None:
        self.point(box)
        choose(self.page, box, option)

    def open_page(self, name: str) -> None:
        sidebar = self.page.locator('section[data-testid="stSidebar"]')
        self.click(sidebar.get_by_text(self.label(name), exact=True).first)

    def expander(self, name: str) -> None:
        self.click(self.page.locator("summary").filter(has_text=self.label(name)).first)

    def scroll_to(self, target: Locator) -> None:
        target.evaluate("element => element.scrollIntoView({behavior: 'smooth', block: 'center'})")
        self.page.wait_for_timeout(1400)
        self.point(target)

    def end(self, hold_ms: int = 2600) -> None:
        self.page.wait_for_timeout(hold_ms)


def related(d: Director) -> None:
    d.say(Step("Open Search", "Abra a Busca"))
    d.open_page("Search")
    d.say(Step("Type the topic in Ranked search", "Digite o tema na Busca ranqueada"))
    d.type(d.page.get_by_label(d.label("Ranked search (BM25)"), exact=True), "memory safety")
    d.say(Step("Keep only the Security top-4", "Fique só com o top-4 de segurança"))
    d.choose(select_box(d.page, d.label("Venue tier scope")), d.label("Security top-4"))
    d.say(
        Step("Paper details: abstract, DOI and BibTeX", "Detalhes do artigo: resumo, DOI e BibTeX")
    )
    d.scroll_to(d.page.get_by_text(d.label("Paper details"), exact=True).first)
    d.page.mouse.wheel(0, 380)
    d.page.wait_for_timeout(1600)
    d.say(Step("Export BibTeX downloads every result", "Exportar BibTeX baixa todos os resultados"))
    d.scroll_to(d.page.get_by_role("button", name=d.label("Export BibTeX")).first)
    d.end()


def review(d: Director) -> None:
    d.say(
        Step(
            "In Search, keep all declared venues", "Na Busca, mantenha todos os veículos declarados"
        )
    )
    d.open_page("Search")
    d.say(
        Step(
            "Topic / tech searches titles and abstracts",
            "Tema / tecnologia busca em títulos e resumos",
        )
    )
    d.type(d.page.get_by_label(d.label("Topic / tech"), exact=True), "ransomware")
    d.say(Step("Require an abstract for screening", "Exija resumo para a triagem"))
    d.expander("Abstract & citation")
    d.choose(select_box(d.page, d.label("Abstract availability / length")), d.label("Has abstract"))
    d.say(
        Step(
            "Export CSV and screen it in a spreadsheet",
            "Exporte o CSV e faça a triagem na planilha",
        )
    )
    d.scroll_to(d.page.get_by_role("button", name=d.label("Export CSV")).first)
    d.say(
        Step(
            "Report: N records of the declared snapshot",
            "Relate: N registros do snapshot declarado",
        )
    )
    d.scroll_to(
        d.page.get_by_text(
            d.label("Active venue scope: {scope}. Corpus: {corpus}.").split("{")[0].strip()
        ).first
    )
    d.end()


def trend(d: Director) -> None:
    d.say(Step("Open Insights", "Abra as Análises"))
    d.open_page("Insights")
    d.say(
        Step("Go to Topic trend and type the topic", "Vá até Tendência de um tema e digite o tema")
    )
    heading = d.page.get_by_role("heading", name=d.label("Topic trend"))
    d.scroll_to(heading)
    d.type(d.page.get_by_label(d.label("Topic"), exact=True).first, "LLM")
    d.say(
        Step(
            "Papers per year, and share of each year's corpus",
            "Artigos por ano e fração do corpus de cada ano",
        )
    )
    d.scroll_to(d.page.get_by_text(d.label.prefix("Papers per year — {total} total")).first)
    d.end(3400)


def people(d: Director) -> None:
    d.say(
        Step(
            "Open Insights, then Researcher Radar",
            "Abra as Análises e depois o Radar de pesquisadores",
        )
    )
    d.open_page("Insights")
    d.scroll_to(d.page.get_by_role("heading", name=d.label("Researcher Radar")))
    d.say(Step("Type the topic", "Digite o tema"))
    d.type(d.page.get_by_label(d.label("Topic (title/abstract contains)"), exact=True), "fuzzing")
    d.say(Step("Limit to the Security top-4", "Limite ao top-4 de segurança"))
    d.choose(select_box(d.page, d.label("Venue tier scope"), 1), d.label("Security top-4"))
    d.say(
        Step(
            "Pick a name: yearly trajectory and coauthors",
            "Escolha um nome: trajetória anual e coautores",
        )
    )
    author_box = select_box(d.page, d.label("Inspect an author's corpus records"))
    d.point(author_box)
    author_box.click()
    d.page.wait_for_timeout(900)
    d.page.get_by_role("option").first.click()
    d.page.wait_for_timeout(SETTLE_MS)
    d.scroll_to(d.page.get_by_text(d.label.prefix("Publication trajectory — {author}")).first)
    d.end(3400)


def awards(d: Director) -> None:
    d.say(Step("In Search, open Awards", "Na Busca, abra Prêmios"))
    d.open_page("Search")
    d.expander("Awards")
    d.say(Step("Tick Award winners only", "Marque Só artigos premiados"))
    d.click(d.page.get_by_text(d.label("Award winners only"), exact=True).first)
    d.say(Step("Add a topic, or leave it empty", "Acrescente um tema, ou deixe em branco"))
    d.type(d.page.get_by_label(d.label("Topic / tech"), exact=True), "privacy")
    d.say(Step("Each result names its award", "Cada resultado traz o nome do prêmio"))
    d.page.mouse.move(900, 420, steps=25)
    d.end(3400)


def surfaces(d: Director) -> None:
    d.page.add_style_tag(
        content="#tv-cap { width: max-content; text-align: center; bottom: 112px; }"
    )
    d.say(
        Step(
            "How much research focuses on edge appliances?",
            "Quanto se pesquisa sobre dispositivos de perímetro?",
        )
    )
    d.open_page("Research intelligence")
    gap = d.page.get_by_text(d.label("Difference (pp)"), exact=True)
    gap.wait_for()
    d.scroll_to(gap)
    d.say(
        Step(
            "Edge appliances: 6.0% of papers vs. 17.2% of KEV entries",
            "Perímetro: 6,0% dos artigos e 17,2% dos registros do KEV",
        )
    )
    d.end(3600)
    d.page.evaluate("window.__tvCaption('', '')")
    d.choose(select_box(d.page, d.label("Exploitation record")), "Project Zero")
    d.say(
        Step(
            "Project Zero: 2.0%. Same papers, opposite gap.",
            "Project Zero: 2,0%. Mesmos artigos, diferença invertida.",
        )
    )
    d.end(3800)
    d.page.evaluate("window.__tvCaption('', '')")
    d.click(d.page.get_by_role("tab", name=d.label("Local reading list")))
    d.say(
        Step(
            "Check local mentions separately. Open a paper in DBLP.",
            "Confira as menções locais à parte. Abra o artigo no DBLP.",
        )
    )
    d.scroll_to(d.page.locator('[data-testid="stDataFrame"]').last)
    d.end(3200)


def preprints(d: Director) -> None:
    d.say(Step("Open Early signal", "Abra o Sinal precoce"))
    d.open_page("Early signal")
    d.say(
        Step(
            "Recent arXiv preprints, flagged by the triage rule",
            "Preprints recentes do arXiv, sinalizados pela regra de triagem",
        )
    )
    d.page.mouse.move(800, 400, steps=25)
    d.page.mouse.wheel(0, 500)
    d.page.wait_for_timeout(2200)
    d.say(
        Step(
            "A triage signal, not a quality judgement",
            "Um sinal de triagem, não um juízo de qualidade",
        )
    )
    d.page.mouse.wheel(0, 500)
    d.end(3000)


SCENES: dict[str, Callable[[Director], None]] = {
    "related": related,
    "review": review,
    "trend": trend,
    "people": people,
    "awards": awards,
    "preprints": preprints,
    "surfaces": surfaces,
}


def encode(raw: Path, start_seconds: float, target: Path) -> None:
    """H.264, no audio, small enough to sit in the page's repository."""
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-loglevel",
            "error",
            "-ss",
            f"{start_seconds:.2f}",
            "-i",
            str(raw),
            "-an",
            "-c:v",
            "libx264",
            "-preset",
            "slow",
            "-crf",
            "30",
            "-pix_fmt",
            "yuv420p",
            "-vf",
            "crop=1280:630:0:0,pad=1280:720:0:45:white"
            if target.name.startswith("surfaces.")
            else "scale=1280:720:flags=lanczos",
            "-movflags",
            "+faststart",
            str(target),
        ],
        check=True,
    )
    poster = target.with_suffix(".jpg")
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-loglevel",
            "error",
            "-sseof",
            "-1.2",
            "-i",
            str(target),
            "-frames:v",
            "1",
            "-q:v",
            "4",
            str(poster),
        ],
        check=True,
    )


def record(url: str, language: str, name: str, scene: Callable[[Director], None]) -> None:
    label = Labels(language)
    with tempfile.TemporaryDirectory() as folder, sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome")
        context = browser.new_context(
            viewport=VIEWPORT,
            record_video_dir=folder,
            record_video_size=VIEWPORT,
            color_scheme="light",
            accept_downloads=True,
        )
        context.add_init_script(OVERLAY)
        opened = time.monotonic()
        page = context.new_page()
        page.goto(f"{url}?lang={language}", wait_until="networkidle")
        page.wait_for_timeout(SETTLE_MS)
        page.evaluate(OVERLAY)
        start = time.monotonic() - opened
        scene(Director(page, label))
        video = page.video
        context.close()
        browser.close()
        raw = Path(video.path())
        OUTPUT.mkdir(parents=True, exist_ok=True)
        encode(raw, start, OUTPUT / f"{name}.{SUFFIX[language]}.mp4")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://localhost:8501/")
    parser.add_argument("--language", choices=tuple(SUFFIX), default="en")
    parser.add_argument("--only", choices=tuple(SCENES), action="append")
    arguments = parser.parse_args()
    if shutil.which("ffmpeg") is None:
        raise SystemExit("ffmpeg is required to encode the clips")
    for name in arguments.only or SCENES:
        record(arguments.url, arguments.language, name, SCENES[name])
        print(f"recorded {name} ({arguments.language})")


if __name__ == "__main__":
    main()
