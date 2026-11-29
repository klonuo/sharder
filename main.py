from __future__ import annotations

import argparse
import os
import random
import re
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

import duckdb
import httpx2 as httpx
from curl_cffi import Session
from curl_cffi.requests import Response as CurlResponse
from curl_cffi.requests.exceptions import RequestException
from loguru import logger
from lxml import html

BASE = os.environ.get('BASE_URL')
PER_PAGE = 100
BURST = 20
REST = 300.0
ATTEMPTS = 5
STAGGER = 2.0
TRANSPORT = os.environ.get('TRANSPORT', 'curl')
IMPERSONATE = os.environ.get('IMPERSONATE', 'chrome')
TIMEOUT = httpx.Timeout(60.0, connect=15.0)
HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
    '(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36 Edg/142.0.0.0',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language': 'mk-MK,mk;q=0.9,en-US;q=0.8,en;q=0.7',
}
NO_DATA = 'Нема податоци за прикажување'

FIELDS = [
    'product_name',
    'sales_price',
    'unit_price',
    'product_description',
    'is_available',
    'regular_price',
    'discounted_price',
    'promotion_type',
    'promotion_duration',
]

SCHEMA = """
create table "{table}" (
    product_name varchar not null,
    sales_price decimal(8, 2) not null,
    regular_price decimal(8, 2),
    is_available boolean not null,
    product_description varchar not null,
    unit_price varchar,
    discounted_price varchar,
    promotion_type varchar,
    promotion_duration varchar,
    updated timestamp
)
"""

CYRILLIC = (
    'А=A Б=B В=V Г=G Д=D Ѓ=Gj Е=E Ж=Zh З=Z Ѕ=Dz И=I Ј=J К=K Л=L Љ=Lj М=M Н=N Њ=Nj '
    'О=O П=P Р=R С=S Т=T Ќ=Kj У=U Ф=F Х=H Ц=C Ч=Ch Џ=Dzh Ш=Sh '
    'а=a б=b в=v г=g д=d ѓ=gj е=e ж=zh з=z ѕ=dz и=i ј=j к=k л=l љ=lj м=m н=n њ=nj '
    'о=o п=p р=r с=s т=t ќ=kj у=u ф=f х=h ц=c ч=ch џ=dzh ш=sh'
)
MK = str.maketrans(dict(pair.split('=') for pair in CYRILLIC.split()))  # ty: ignore[no-matching-overload]


def normalize(name: str) -> str:
    latin = name.translate(MK).strip().lower()
    return re.sub(r'[^0-9a-z]+', '_', latin).removeprefix('tineks_')


class Client:
    def __init__(self) -> None:
        if TRANSPORT == 'curl':
            self.client = Session(
                impersonate=IMPERSONATE or None,
                verify=False,
                max_redirects=10,
                headers=HEADERS,
                timeout=(TIMEOUT.connect, TIMEOUT.read),
            )
        else:
            self.client = httpx.Client(verify=False, follow_redirects=True, headers=HEADERS, timeout=TIMEOUT)
        logger.info(f'transport {TRANSPORT} (impersonate={IMPERSONATE or None})')
        self.used = 0
        self.requests = 0

    def _rest(self) -> None:
        if self.used >= BURST:
            logger.info(f'{self.used} requests spent, resting {REST:.0f}s for a fresh quota')
            time.sleep(REST)
            self.used = 0

    @staticmethod
    def _backoff(attempt: int) -> None:
        delay = min(2.0**attempt, 60.0) * random.uniform(0.5, 1.5)
        time.sleep(delay)

    def get(self, url: str) -> httpx.Response | CurlResponse:
        last: Exception | None = None
        for attempt in range(1, ATTEMPTS + 1):
            self._rest()
            self.used += 1
            self.requests += 1
            try:
                r = self.client.get(url)
            except (httpx.RequestError, RequestException) as e:
                last = e
                logger.warning(f'{e!r} for {url} (attempt {attempt}/{ATTEMPTS})')
                self._backoff(attempt)
                continue
            if r.status_code == 200:
                return r
            if r.status_code in (403, 429):
                last = RuntimeError(f'HTTP {r.status_code}')
                logger.warning(f'{r.status_code} for {url}, resting {REST:.0f}s')
                time.sleep(REST)
                self.used = 0
                continue
            if r.status_code >= 500:
                last = RuntimeError(f'HTTP {r.status_code}')
                logger.warning(f'{r.status_code} for {url} (attempt {attempt}/{ATTEMPTS})')
                self._backoff(attempt)
                continue
            r.raise_for_status()

        raise RuntimeError(f'gave up on {url} after {ATTEMPTS} attempts') from last

    def close(self) -> None:
        self.client.close()


def get_markets(client: Client) -> dict[str, str]:
    doc = html.fromstring(client.get(BASE).content)  # ty: ignore[invalid-argument-type]
    markets = {}
    for option in doc.xpath('//select[@name="org"]/option'):
        value = (option.get('value') or '').strip()
        if value:
            markets[value] = option.text_content().strip()

    return markets


def parse_articles(content: bytes) -> int:
    doc = html.fromstring(content)
    line = doc.xpath('//div[contains(@class, "card")]/p[@class="text-muted"]')[0].text_content()
    match = re.search(r'(\d+) артикли', line)
    if match is None:
        raise ValueError(f'no article count in {line[:80]!r}')

    return int(match.group(1))


def parse_rows(content: bytes) -> list[list[str | None]]:
    doc = html.fromstring(content)
    rows = []
    for tr in doc.xpath('//table/tbody/tr'):
        cells = [' '.join(cell.text_content().split()) for cell in tr.xpath('./td')]
        if cells:
            rows.append((cells + [None] * len(FIELDS))[: len(FIELDS)])

    return rows


def to_price(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return float(re.sub(r' ден\.$', '', value).strip())
    except ValueError:
        return None


def clean(rows: list[list[str | None]], now: datetime) -> list[tuple]:
    cleaned = []
    unpriced = 0
    for cells in rows:
        cells = [None if cell == NO_DATA else cell for cell in cells]
        name, sales, unit, description, available, regular, discounted, promo_type, promo_duration = cells
        sales = to_price(sales)
        regular = to_price(regular)
        if sales is None and regular is None:
            unpriced += 1
            continue
        cleaned.append(
            (
                name or '',
                sales if sales is not None else regular,
                regular if regular is not None else sales,
                bool(available and 'Да' in available),
                description or '',
                unit,
                discounted,
                promo_type,
                promo_duration,
                now,
            )
        )

    unique = {}
    for row in cleaned:
        unique.setdefault((row[0], row[1], row[2], row[3], row[4], *row[6:]), row)

    keys = Counter((row[0], row[4]) for row in unique.values())
    final = [row for row in unique.values() if keys[(row[0], row[4])] == 1]

    if unpriced or len(final) != len(unique):
        logger.warning(f'dropped {unpriced} rows without a price, {len(unique) - len(final)} duplicate products')

    return final


def write(con: duckdb.DuckDBPyConnection, table: str, rows: list[tuple]) -> None:
    con.execute(f'drop table if exists "{table}"')
    con.execute(SCHEMA.format(table=table))
    if rows:
        con.executemany(f'insert into "{table}" values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)', rows)


def process(client: Client, con: duckdb.DuckDBPyConnection, org: str, name: str, now: datetime) -> int:
    first = client.get(f'{BASE}?page=1&perPage={PER_PAGE}&org={org}')
    articles = parse_articles(first.content)
    if not articles:
        logger.warning(f'{name}: no price list published')

        return 0

    pages = -(-articles // PER_PAGE)
    rows = parse_rows(first.content)
    for page in range(2, pages + 1):
        rows.extend(parse_rows(client.get(f'{BASE}?page={page}&perPage={PER_PAGE}&org={org}').content))

    final = clean(rows, now)
    table = normalize(name)
    write(con, table, final)
    logger.info(f'{table}: {articles} articles, {pages} pages, {len(final)} rows')

    return len(final)


def merge(folder: Path, out: Path) -> None:
    shards = sorted(folder.glob('*.duckdb'))
    if not shards:
        raise SystemExit(f'no shard databases in {folder}')

    if out.exists():
        out.unlink()
    con = duckdb.connect(str(out))
    for i, path in enumerate(shards):
        alias = f'shard{i}'
        con.execute(f"attach '{path.as_posix()}' as {alias} (read_only)")
        tables = [
            row[0]
            for row in con.execute('select table_name from information_schema.tables where table_catalog = ?', [alias]).fetchall()
        ]
        for table in tables:
            exists = con.execute(
                'select 1 from information_schema.tables where table_catalog = current_database() and table_name = ?',
                [table],
            ).fetchone()
            if exists:
                con.execute(f'insert into "{table}" select * from {alias}."{table}"')
            else:
                con.execute(f'create table "{table}" as select * from {alias}."{table}"')
        con.execute(f'detach {alias}')
        logger.info(f'{path.name}: {len(tables)} tables')

    total = con.execute('select count(*) from information_schema.tables where table_catalog = current_database()').fetchone()[0]  # ty: ignore[not-subscriptable]
    con.close()
    logger.info(f'{out}: {total} market tables')


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--shard', type=int, default=0, help='index of this shard')
    parser.add_argument('--shards', type=int, default=1, help='total number of shards')
    parser.add_argument('--out', type=Path, default=Path('tinex.duckdb'))
    parser.add_argument('--merge', type=Path, metavar='DIR', help='merge the shard databases in DIR instead')
    parser.add_argument('--limit', type=int, default=0, help='only this many markets of the shard, for a smoke test')
    args = parser.parse_args()
    args.out.parent.mkdir(parents=True, exist_ok=True)

    if args.merge:
        merge(args.merge, args.out)

        return

    client = Client()
    con = duckdb.connect(str(args.out))
    try:
        if args.shard:
            delay = args.shard * STAGGER
            logger.info(f'shard {args.shard}: waiting {delay:.0f}s before the listing request')
            time.sleep(delay)

        markets = list(get_markets(client).items())
        picked = markets[args.shard :: args.shards][: args.limit or None]
        logger.info(f'shard {args.shard}/{args.shards}: {len(picked)} of {len(markets)} markets')

        now = datetime.now().replace(microsecond=0)
        total = 0
        published = 0
        failed = []
        for org, name in picked:
            try:
                rows = process(client, con, org, name, now)
                total += rows
                published += bool(rows)
            except Exception:  # noqa: BLE001
                logger.exception(f'{name}: failed, left out of this shard')
                failed.append(name)

        logger.info(f'{args.out}: {total} rows from {published} of {len(picked)} markets in {client.requests} requests')
        if failed:
            logger.error(f'{len(failed)} markets failed, left out of this shard: {", ".join(failed)}')
        if picked and len(failed) == len(picked):
            raise SystemExit(1)
    finally:
        con.close()
        client.close()


if __name__ == '__main__':
    main()
