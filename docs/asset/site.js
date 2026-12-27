"use strict";

const samples = {
  sync: {
    toml: `[dependencies]
rustfs-kafka = "1.6.1"`,

    producer: `use rustfs_kafka::producer::{Producer, Record};

fn main() -> rustfs_kafka::Result<()> {
    let hosts = vec!["localhost:9092".to_owned()];
    let mut producer = Producer::from_hosts(hosts)
        .create()?;

    let record = Record::from_value("events", "Hello, Kafka!");
    producer.send(&record)?;
    Ok(())
}`,

    consumer: `use rustfs_kafka::consumer::{
    Consumer, FetchOffset, GroupOffsetStorage,
};

fn main() -> rustfs_kafka::Result<()> {
    let hosts = vec!["localhost:9092".to_owned()];
    let mut consumer = Consumer::from_hosts(hosts)
        .with_topic("events".to_owned())
        .with_group("demo-sync".to_owned())
        .with_fallback_offset(FetchOffset::Earliest)
        .with_offset_storage(Some(GroupOffsetStorage::Kafka))
        .create()?;

    for batch in consumer.poll()?.iter() {
        for msg in batch.messages() {
            let text = String::from_utf8_lossy(&msg.value);
            println!("{text}");
        }
        consumer.consume_messageset(&batch)?;
    }
    consumer.commit_consumed()?;
    Ok(())
}`,

    broker: `use rustfs_kafka::client::KafkaClient;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let hosts = vec!["localhost:9092".to_owned()];
    let mut client = KafkaClient::new(hosts);
    let reply = client.fetch_api_versions()?;

    if reply.error_code != 0 {
        return Err(format!("Kafka error {}", reply.error_code).into());
    }
    for api in reply.api_keys {
        println!("{api:?}");
    }
    Ok(())
}`,
  },
  async: {
    toml: `[dependencies]
rustfs-kafka = "1.6.1"
rustfs-kafka-async = "1.6.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }`,

    producer: `use rustfs_kafka::producer::Record;
use rustfs_kafka_async::AsyncProducer;

#[tokio::main]
async fn main() -> rustfs_kafka::Result<()> {
    let hosts = vec!["localhost:9092".to_owned()];
    let producer = AsyncProducer::builder(hosts)
        .build().await?;

    let record = Record::from_value("events", "Hello, Kafka!");
    producer.send(&record).await?;
    producer.close().await?;
    Ok(())
}`,

    consumer: `use rustfs_kafka::consumer::FetchOffset;
use rustfs_kafka_async::AsyncConsumer;

#[tokio::main]
async fn main() -> rustfs_kafka::Result<()> {
    let hosts = vec!["localhost:9092".to_owned()];
    let mut consumer = AsyncConsumer::builder(hosts)
        .with_topic("events".to_owned())
        .with_group("demo-async".to_owned())
        .with_fallback_offset(FetchOffset::Earliest)
        .build().await?;

    for batch in consumer.poll().await?.iter() {
        for msg in batch.messages() {
            let text = String::from_utf8_lossy(&msg.value);
            println!("{text}");
        }
    }
    consumer.commit().await?;
    consumer.close().await?;
    Ok(())
}`,

    broker: `use rustfs_kafka_async::AsyncKafkaClient;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let hosts = vec!["localhost:9092".to_owned()];
    let mut client = AsyncKafkaClient::new(hosts).await?;
    let reply = client.fetch_api_versions().await?;

    if reply.error_code != 0 {
        return Err(format!("Kafka error {}", reply.error_code).into());
    }
    for api in reply.api_keys {
        println!("{api:?}");
    }
    Ok(())
}`,
  },
};

const root = document.documentElement;
const nav = document.querySelector("#nav");
const menu = document.querySelector("#menu");
const language = document.querySelector("#language");
const languages = document.querySelector("#languages");
const languageKey = "rustfs-kafka.language";
const englishTitle = document.title;
const meta = document.querySelector('meta[name="description"]');
const englishDescription = meta.content;

function setLanguage(lang) {
  const chinese = lang === "zh-CN";
  root.lang = lang;
  document.title = chinese ? "RustFS Kafka — Apache Kafka Rust 客户端" : englishTitle;
  meta.content = chinese
    ? "使用 rustfs-kafka 和 rustfs-kafka-async 构建 Kafka 生产者、消费者与集群管理工具，查看同步和 Tokio 异步示例。"
    : englishDescription;
  document.querySelectorAll("[data-zh]").forEach(el => {
    el.dataset.en ??= el.textContent;
    el.textContent = chinese ? el.dataset.zh : el.dataset.en;
  });
  document.querySelectorAll("[data-zh-label]").forEach(el => {
    el.dataset.enLabel ??= el.getAttribute("aria-label");
    el.setAttribute("aria-label", chinese ? el.dataset.zhLabel : el.dataset.enLabel);
  });
  languages.querySelectorAll("button").forEach(button => {
    button.setAttribute("aria-pressed", button.lang === lang);
  });
}

function closeMenus() {
  languages.hidden = true;
  nav.classList.remove("open");
  menu.setAttribute("aria-expanded", "false");
  language.setAttribute("aria-expanded", "false");
}

language.addEventListener("click", () => {
  const open = languages.hidden;
  closeMenus();
  languages.hidden = !open;
  language.setAttribute("aria-expanded", open);
});
languages.querySelectorAll("button").forEach(button => {
  button.addEventListener("click", () => {
    setLanguage(button.lang);
    try { localStorage.setItem(languageKey, button.lang); } catch { /* Storage is optional. */ }
    closeMenus();
    language.focus();
  });
});
try {
  if (localStorage.getItem(languageKey) === "zh-CN") setLanguage("zh-CN");
} catch { /* Keep English when storage is unavailable. */ }

menu.addEventListener("click", () => {
  const open = !nav.classList.contains("open");
  closeMenus();
  nav.classList.toggle("open", open);
  menu.setAttribute("aria-expanded", open);
  if (open) nav.querySelector("a").focus();
});
document.addEventListener("click", event => {
  if (!event.target.closest(".language, #menu")) closeMenus();
});
document.addEventListener("keydown", event => {
  if (event.key !== "Escape") return;
  if (!languages.hidden) language.focus();
  if (nav.classList.contains("open")) menu.focus();
  closeMenus();
});
document.addEventListener("focusin", event => {
  if (!languages.hidden && !event.target.closest(".language")) closeMenus();
  if (nav.classList.contains("open") && !event.target.closest("nav, #menu")) closeMenus();
});

const links = [...nav.querySelectorAll("a")];
const sections = links.map(link => document.querySelector(link.hash));
function highlightSection() {
  const line = document.querySelector(".topbar").offsetHeight + 35;
  const bottom = window.scrollY + window.innerHeight >= root.scrollHeight - 2;
  const current = bottom ? sections.at(-1) : sections.findLast(s => s.getBoundingClientRect().top <= line);
  links.forEach((link, i) => {
    if (sections[i] === current) link.setAttribute("aria-current", "location");
    else link.removeAttribute("aria-current");
  });
}
window.addEventListener("scroll", highlightSection, { passive: true });
window.addEventListener("resize", highlightSection);

// Keep the displayed example, selectable text, and clipboard source identical.
const toml = document.querySelector("#toml");
const rust = document.querySelector("#rust");
const tokens = /("[^"]*")|(\b(?:use|fn|let|mut|async|await|for|in|if|return|dyn)\b)|(\b[A-Z]\w*)|(\b\w+!|#\[.*?\])/g;
function renderExample() {
  const mode = document.querySelector('[data-mode][aria-pressed="true"]').dataset.mode;
  const example = document.querySelector('[data-example][aria-pressed="true"]').dataset.example;
  document.querySelector("#message-hint").hidden = example === "broker";
  document.querySelector("#broker-hint").hidden = example !== "broker";
  toml.textContent = samples[mode].toml;
  rust.replaceChildren();
  samples[mode][example].split("\n").forEach((line, i) => {
    if (i) rust.append("\n");
    const row = document.createElement("span");
    let start = 0;
    for (const match of line.matchAll(tokens)) {
      row.append(line.slice(start, match.index));
      const token = document.createElement("span");
      token.className = match[1] ? "string" : match[2] ? "keyword" : match[3] ? "type" : "macro";
      token.textContent = match[0];
      row.append(token);
      start = match.index + match[0].length;
    }
    row.append(line.slice(start));
    rust.append(row);
  });
  rust.parentElement.scrollLeft = 0;
  highlightSection();
}

document.querySelectorAll("[data-mode], [data-example]").forEach(button => {
  button.addEventListener("click", () => {
    button.parentElement.querySelector('[aria-pressed="true"]').setAttribute("aria-pressed", "false");
    button.setAttribute("aria-pressed", "true");
    renderExample();
  });
});
renderExample();

const toast = document.querySelector(".toast");
let toastTimer;
document.querySelectorAll("[data-copy]").forEach(button => {
  button.addEventListener("click", async () => {
    const source = document.getElementById(button.dataset.copy);
    const chinese = root.lang === "zh-CN";
    clearTimeout(toastTimer);
    try {
      await navigator.clipboard.writeText(source.textContent);
      const icon = button.querySelector("use");
      icon.setAttribute("href", "#check");
      button.classList.add("done");
      toast.textContent = chinese ? "已复制到剪贴板" : "Copied to clipboard";
      setTimeout(() => {
        icon.setAttribute("href", "#copy");
        button.classList.remove("done");
      }, 1600);
    } catch {
      window.getSelection().selectAllChildren(source);
      toast.textContent = chinese ? "文本已选中，请按 Ctrl+C 或 ⌘C 复制" : "Text selected. Press Ctrl+C or ⌘C to copy.";
    }
    toastTimer = setTimeout(() => { toast.textContent = ""; }, 2400);
  });
});
