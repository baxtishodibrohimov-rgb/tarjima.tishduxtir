# Darslik Studiyasi plagini (Claude)

1. Saytda: **Sozlamalar → Agent (Claude) → Yangi kalit yaratish**. Kalit `dsa_...` bilan boshlanadi.
2. Claude Code:
   - Plagin bilan: `export DARSLIK_TOKEN=dsa_...`, keyin plaginni o'rnating.
   - Plaginsiz, bitta buyruq: `claude mcp add --transport http darslik https://tarjima.tishduxtir.com/mcp --header "Authorization: Bearer dsa_..."`
3. Claude ilovasi (telefon yoki sayt): **Sozlamalar → Connectors → Add custom connector**, URL:
   `https://tarjima.tishduxtir.com/mcp?token=dsa_...`

Keyin Claude'ga oddiy so'z bilan ayting, masalan: "Kutubxonadagi «Implantatsiya 3-dars» videosini boshidan oxirigacha tayyorla".
