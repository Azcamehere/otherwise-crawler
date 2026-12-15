#!/usr/bin/env python3
"""Collect English Wikipedia article TITLES and category membership per topic. No article text is fetched.

Uses the public MediaWiki API (list=categorymembers). Seed categories come from a built-in table keyed by the
sector/field/subfield names of archive-sources.tsv. Records follow the works.jsonl shape of collect_openalex.py
(id, title, year, collection_subfield, record_kind) plus the keys corpus_graph.json_documents reads
(sector, field, subfield, source, text=title). Only titles and category names are kept.
Content is CC BY-SA; derived graphs/vectors only, no redistribution of source text.
"""
import argparse
import datetime
import http.client
import json
import pathlib
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import shard as sharding

API = "https://en.wikipedia.org/w/api.php"
AGENT = ("otherwise-research-crawler (research corpus; "
         "contact via GitHub repo azcamehere/otherwise-crawler)")
MAX_DEPTH = 2
MAX_SUBCATS = 25        # subcategories followed per category
MAX_CATEGORIES = 300    # hard bound on categories visited per seed
BAD_PREFIX = ("list of ", "lists of ", "index of ", "outline of ", "timeline of ", "glossary of ")

def _t(sector, field, subfield, *cats):
    return {"sector": sector, "field": field, "subfield": subfield, "categories": list(cats)}

SEEDS = [
    _t("science", "physics", "general_physics", "Physics", "Classical mechanics", "Thermodynamics"),
    _t("science", "physics", "astrophysics", "Astrophysics", "Cosmology"),
    _t("science", "physics", "quantum_physics", "Quantum mechanics", "Particle physics"),
    _t("science", "chemistry", "general_chemistry", "Chemistry", "Organic chemistry", "Chemical reactions"),
    _t("science", "biology", "general_biology", "Biology", "Ecology", "Evolutionary biology"),
    _t("science", "medicine", "public_health", "Public health", "Epidemiology"),
    _t("science", "medicine", "clinical_reference", "Clinical medicine", "Diseases and disorders"),
    _t("science", "genetics", "reference", "Genetics", "Molecular biology"),
    _t("science", "mathematics", "reference", "Mathematics", "Algebra", "Mathematical analysis"),
    _t("science", "earth_science", "geological_survey", "Earth sciences", "Geology", "Meteorology"),
    _t("science", "engineering", "reference", "Engineering", "Electrical engineering", "Mechanical engineering"),
    _t("humanities", "philosophy", "encyclopedia", "Philosophy", "Ethics", "Epistemology"),
    _t("humanities", "logic", "reference", "Logic", "Mathematical logic"),
    _t("humanities", "linguistics", "reference", "Linguistics", "Syntax", "Phonology"),
    _t("creative", "visual_art", "art_history", "Visual arts", "Painting", "Art movements"),
    _t("creative", "music", "theory", "Music theory", "Musical instruments"),
    _t("creative", "architecture", "practice", "Architecture", "Architectural styles"),
    _t("creative", "film", "criticism", "Film", "Film genres"),
    _t("creative", "literature", "poetry", "Poetry", "Literary genres"),
    _t("creative", "design", "museum", "Design", "Graphic design", "Industrial design"),
    _t("business", "economics", "monetary_economics", "Economics", "Monetary economics", "Macroeconomics"),
    _t("business", "finance", "finance_reference", "Finance", "Financial markets", "Banking"),
    _t("business", "management", "management_ideas", "Management", "Business terms", "Entrepreneurship"),
    _t("invention", "diy", "projects", "Do it yourself", "Hobby electronics", "Maker culture"),
    _t("invention", "hacking", "hacker_culture", "Hacker culture", "Computer security"),
    _t("invention", "foss", "articles", "Free software", "Open-source software"),
    _t("invention", "startups", "essays", "Startup companies", "Venture capital"),
    _t("invention", "emerging_tech", "news", "Emerging technologies", "Robotics", "Artificial intelligence"),
    _t("invention", "crowdfunding", "stories", "Crowdfunding"),
    _t("society", "politics", "policy_analysis", "Politics", "Political science", "Public policy"),
    _t("society", "current_events", "news", "Sociology", "Human rights", "Social issues"),
    # AI sector. Category names are checked live by a validation run (tasks/todo.md); an absent category yields nothing.
    _t("ai", "llm", "encyclopedia", "Large language models", "Natural language processing", "Generative artificial intelligence"),
    _t("ai", "neural_nets", "encyclopedia", "Artificial neural networks", "Deep learning", "Machine learning algorithms"),
    _t("ai", "computer_vision", "encyclopedia", "Computer vision"),
    _t("ai", "agents_orchestration", "encyclopedia", "Multi-agent systems", "Software agents"),
    _t("ai", "prompting", "encyclopedia", "Chatbots", "Virtual assistants"),
    _t("ai", "safety_alignment", "encyclopedia", "AI safety", "Existential risk from artificial intelligence"),
    _t("ai", "hypothetical", "encyclopedia", "Philosophy of artificial intelligence", "Technological singularity"),
    _t("ai", "research_experimental", "encyclopedia", "Machine learning", "Artificial intelligence benchmarks"),
    _t("ai", "models_available", "encyclopedia", "OpenAI", "Anthropic", "Google DeepMind", "Text-to-image generation", "Generative pre-trained transformers"),
    _t("ai", "robotics", "encyclopedia", "Robotics", "Industrial robots", "Autonomous robots"),
    _t("ai", "automation", "encyclopedia", "Automation", "Industrial automation", "Control engineering", "Unmanned vehicles"),
    _t("ai", "fiction", "encyclopedia", "Artificial intelligence in fiction", "Fictional robots", "Fictional artificial intelligences", "Robots in literature"),
    _t("ai", "nonfiction", "encyclopedia", "Books about artificial intelligence", "Artificial intelligence researchers"),

]

def select_seeds(topic, table=SEEDS):
    chosen = [s for s in table if topic in (s["sector"], s["field"], s["subfield"])]
    if not chosen:
        raise ValueError("Unknown topic: " + topic)
    return chosen

def clean_title(title):
    """Return a normalized article title, or None if it is not a plain encyclopedia article title."""
    title = " ".join(str(title or "").split())
    if not title or len(title) > 200 or ":" in title:
        return None
    low = title.lower()
    if low.startswith(BAD_PREFIX) or "(disambiguation)" in low or low.endswith(" (disambiguation)"):
        return None
    if re.fullmatch(r"[\d\W_]+", title):
        return None
    return title

def members(category, kind, fetch, limit):
    """Yield category members of one kind ('page' or 'subcat'), following cmcontinue; stop after `limit` raw rows."""
    params = {"action": "query", "list": "categorymembers", "format": "json", "formatversion": "2",
              "cmtitle": "Category:" + category, "cmtype": kind, "cmprop": "ids|title|type",
              "cmnamespace": "14" if kind == "subcat" else "0", "cmlimit": str(min(500, max(1, limit))),
              "maxlag": "5"}
    seen = 0
    while seen < limit:
        data = fetch(dict(params))
        for row in (data.get("query") or {}).get("categorymembers", []):
            yield row
            seen += 1
            if seen >= limit:
                return
        cont = (data.get("continue") or {}).get("cmcontinue")
        if not cont:
            return
        params["cmcontinue"] = cont

def crawl_seed(seed_category, per_category, depth, fetch, seen_pageids, seen_categories=None):
    """BFS from one seed category to `depth`; yield (category, record fields) with pageid dedupe across the run."""
    if not 0 <= depth <= MAX_DEPTH:
        raise ValueError("depth must be between 0 and %d" % MAX_DEPTH)
    seen_categories = set() if seen_categories is None else seen_categories
    level = [seed_category]
    for d in range(depth + 1):
        nxt = []
        for cat in level:
            if cat in seen_categories or len(seen_categories) >= MAX_CATEGORIES:
                continue
            seen_categories.add(cat)
            kept = 0
            # Over-fetch rows so filtered or duplicate titles do not starve the quota.
            for row in members(cat, "page", fetch, per_category * 3):
                title = clean_title(row.get("title"))
                pid = row.get("pageid")
                if title is None or not isinstance(pid, int) or pid in seen_pageids:
                    continue
                seen_pageids.add(pid)
                yield cat, {"pageid": pid, "title": title}
                kept += 1
                if kept >= per_category:
                    break
            if d < depth:
                for row in members(cat, "subcat", fetch, MAX_SUBCATS):
                    name = str(row.get("title") or "")
                    if name.startswith("Category:"):
                        nxt.append(" ".join(name[9:].split()))
        level = nxt

def make_fetch(delay=1.0, sleep=time.sleep, urlopen=urllib.request.urlopen):
    """Polite MediaWiki client: descriptive User-Agent, maxlag, delay, retry/backoff on 429/5xx and maxlag errors."""
    last = [0.0]
    def fetch(params):
        url = API + "?" + urllib.parse.urlencode(params)
        request = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "application/json"})
        for attempt in range(5):
            wait = delay - (time.monotonic() - last[0])
            if wait > 0:
                sleep(wait)
            last[0] = time.monotonic()
            try:
                with urlopen(request, timeout=60) as response:
                    data = json.load(response)
            except urllib.error.HTTPError as exc:
                if exc.code not in (429, 500, 502, 503, 504) or attempt == 4:
                    raise
                try:
                    pause = float(exc.headers.get("Retry-After", 2 ** attempt))
                except (ValueError, AttributeError, TypeError):
                    pause = 2 ** attempt
                sleep(min(60, max(1, pause)))
                continue
            except (urllib.error.URLError, TimeoutError, http.client.HTTPException, json.JSONDecodeError):
                # a timeout, refused connection or response cut off mid-body is transient, like a 5xx
                if attempt == 4:
                    raise
                sleep(min(60, 2 ** (attempt + 1)))
                continue
            if (data.get("error") or {}).get("code") == "maxlag":
                if attempt == 4:
                    raise RuntimeError("MediaWiki maxlag persisted")
                sleep(min(60, 2 ** (attempt + 1)))
                continue
            if "error" in data:
                raise RuntimeError("MediaWiki error: " + str(data["error"].get("code")))
            return data
        raise RuntimeError("Unreachable")
    return fetch

def collect(topic, per_category, depth, fetch, shard_spec=None, table=SEEDS):
    """Return (records, per-seed stats). Records are deduplicated by pageid across all seeds."""
    selected = select_seeds(topic, table)
    units = [(s, c) for s in selected for c in s["categories"]]
    owned = set(sharding.select([c for _, c in units], shard_spec))
    seen, records, stats = set(), [], {}
    for seed, cat in units:
        if cat not in owned:
            continue
        count = 0
        for found_in, rec in crawl_seed(cat, per_category, depth, fetch, seen):
            sub = {k: seed[k] for k in ("sector", "field", "subfield")}
            records.append({
                "id": "wp%d" % rec["pageid"], "pageid": rec["pageid"], "title": rec["title"], "text": rec["title"],
                "year": None, "type": "article", **sub, "source": "en.wikipedia.org", "domain": "wikipedia",
                "seed_category": cat, "category": found_in, "record_kind": "wikipedia_title",
                "collection_subfield": dict(sub),
            })
            count += 1
        stats[cat] = {"kept": count}
    return records, stats

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic", help="sector, field or subfield name from archive-sources.tsv")
    p.add_argument("--per-category", type=int, default=100)
    p.add_argument("--depth", type=int, default=1, help="subcategory levels to follow (0-2)")
    p.add_argument("--shard", help="I/N shard of the seed categories")
    p.add_argument("--seed", type=int, default=42, help="recorded in the manifest; collection order is deterministic")
    p.add_argument("--delay", type=float, default=1.0)
    p.add_argument("--output", type=pathlib.Path, required=True,
                   help="New output directory; refuses to overwrite an existing collection")
    args = p.parse_args()
    if not 1 <= args.per_category <= 5000:
        p.error("per-category must be between 1 and 5000")
    if not 0 <= args.depth <= MAX_DEPTH:
        p.error("depth must be between 0 and %d" % MAX_DEPTH)
    try:
        select_seeds(args.topic)
        if args.shard:
            sharding.parse(args.shard)
    except ValueError as exc:
        p.error(str(exc))
    run(args, make_fetch(max(0.5, args.delay)))

def run(args, fetch):
    args.output.mkdir(parents=True, exist_ok=False)
    manifest = {"source": API, "collection_date": datetime.date.today().isoformat(), "topic": args.topic,
                "seed": args.seed, "per_category": args.per_category, "depth": args.depth,
                "shard": args.shard, "language": "en", "record_kind": "wikipedia_title",
                "license_note": "Titles and category names only; no article text retained.",
                "status": "incomplete", "categories": {}}
    path = args.output / "manifest.json"
    save = lambda: path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    save()
    records, stats = collect(args.topic, args.per_category, args.depth, fetch, args.shard)
    with (args.output / "works.jsonl").open("w", encoding="utf-8") as out:
        for r in records:
            out.write(json.dumps(r, ensure_ascii=False) + "\n")
    manifest["categories"] = stats
    manifest["records"] = len(records)
    manifest["status"] = "complete"
    save()

if __name__ == "__main__":
    main()
