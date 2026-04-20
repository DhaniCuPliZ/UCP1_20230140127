# -*- coding: utf-8 -*-
import sys
import io
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

import requests
from bs4 import BeautifulSoup
from pymongo import MongoClient, UpdateOne
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urljoin
from datetime import datetime
import re

# ==================== MONGODB ====================
MONGO_URI = "mongodb+srv://RafliRamadhaniOK:1234567890@cluster0.hijuwko.mongodb.net/"
DATABASE_NAME = "cnbc_sustainability_db"
COLLECTION_NAME = "articles"

client = MongoClient(
    MONGO_URI,
    tlsAllowInvalidCertificates=True,
    serverSelectionTimeoutMS=30000
)

collection = client[DATABASE_NAME][COLLECTION_NAME]
collection.create_index("url", unique=True)

try:
    client.admin.command('ping')
    print("[OK] Connected to MongoDB Atlas")
except Exception as e:
    print(f"[ERROR] MongoDB connection failed: {e}")
    exit()

# ==================== CONFIG ====================
BASE_URL = "https://www.cnbcindonesia.com"

SOURCE_PAGES = [
    "https://www.cnbcindonesia.com/tag/esg",
    "https://www.cnbcindonesia.com/tag/esg?page=2",
    "https://www.cnbcindonesia.com/tag/esg-sustainability-forum",
]

MAX_DOCUMENTS = 10

ARTICLE_PATTERN = re.compile(
    r'https://www\.cnbcindonesia\.com/'
    r'(news|research|market|tech|lifestyle|entrepreneur|syariah|mymoney|cuap-cuap-cuan)'
    r'/\d{14}-\d+-\d+/.+'
)

session = requests.Session()
headers = {
    "User-Agent": "Mozilla/5.0"
}

total_documents = 0


# ==================== SCRAPE DETAIL ====================
def get_article_detail(article_url, judul):
    try:
        resp = session.get(article_url, headers=headers, timeout=10)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, 'lxml')

        # tanggal
        tanggal = None
        meta_date = soup.find('meta', {'property': 'article:published_time'})
        if meta_date:
            tanggal = meta_date.get('content')

        # author
        author = None
        meta_author = soup.find('meta', {'name': 'author'})
        if meta_author:
            author = meta_author.get('content')

        # tags
        tags = None
        meta_tag = soup.find('meta', {'name': 'keywords'})
        if meta_tag:
            tags = meta_tag.get('content')

        # isi berita
        isi_berita = ''
        content_div = soup.select_one('.detail_text')
        if content_div:
            paragraphs = content_div.find_all('p')
            isi_berita = ' '.join([p.get_text(strip=True) for p in paragraphs])

        # thumbnail
        thumbnail = None
        og = soup.find('meta', {'property': 'og:image'})
        if og:
            thumbnail = og.get('content')

        return {
            "url": article_url,
            "judul": judul,
            "tanggal_publish": tanggal,
            "author": author,
            "tag_kategori": tags,
            "isi_berita": isi_berita,
            "thumbnail": thumbnail,
            "scraped_at": datetime.now()
        }

    except Exception as e:
        print(f"[ERROR] Detail gagal: {article_url}")
        return None


# ==================== AMBIL LINK ====================
def get_links(page_url):
    links = []
    try:
        resp = session.get(page_url, headers=headers, timeout=10)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, 'lxml')

        seen = set()

        for a in soup.find_all('a', href=True):
            href = a['href']

            if href.startswith('/'):
                href = BASE_URL + href

            if ARTICLE_PATTERN.match(href) and href not in seen:
                seen.add(href)

                judul = a.get_text(strip=True) or "No Title"
                links.append((href, judul[:150]))

        print(f"[INFO] {len(links)} link dari {page_url}")
        return links

    except Exception as e:
        print(f"[ERROR] Link gagal: {page_url}")
        return []


# ==================== MAIN ====================
def crawl():
    global total_documents

    print("\n🚀 Crawling mulai:", datetime.now())

    all_links = []

    for page in SOURCE_PAGES:
        if len(all_links) >= MAX_DOCUMENTS * 3:
            break
        all_links.extend(get_links(page))

    # unique
    unique_links = {}
    for url, jdl in all_links:
        unique_links[url] = jdl

    links = list(unique_links.items())
    print(f"[INFO] Total link unik: {len(links)}")

    results = []
    tasks = []

    with ThreadPoolExecutor(max_workers=5) as executor:
        for url, judul in links:
            if total_documents >= MAX_DOCUMENTS:
                break
            tasks.append(executor.submit(get_article_detail, url, judul))

        for future in as_completed(tasks):
            if total_documents >= MAX_DOCUMENTS:
                break

            detail = future.result()
            if detail:
                results.append(
                    UpdateOne(
                        {"url": detail["url"]},
                        {
                            "$set": detail,
                            "$currentDate": {"updated_at": True}
                        },
                        upsert=True
                    )
                )

                total_documents += 1
                print(f"[OK] {total_documents}/{MAX_DOCUMENTS} - {detail['judul'][:60]}")

    # simpan
    if results:
        res = collection.bulk_write(results, ordered=False)
        print(f"[SUCCESS] Inserted: {res.upserted_count}, Modified: {res.modified_count}")
    else:
        print("[WARNING] Tidak ada data")

    print("🎉 Selesai\n")


# ==================== RUN ====================
if __name__ == "__main__":
    crawl()