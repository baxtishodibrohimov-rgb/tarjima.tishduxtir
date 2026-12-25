# Darslik Studiyasi plagini (Claude)

1. Saytda: **Sozlamalar → Agent (Claude) → Yangi kalit yaratish**. Kalit `dsa_...` bilan boshlanadi.
2. Claude Code (ixtiyoriy):
   - Plagin bilan: `export DARSLIK_TOKEN=dsa_...`, keyin plaginni o'rnating.
   - Plaginsiz, bitta buyruq: `claude mcp add --transport http darslik https://tarjima.tishduxtir.com/mcp --header "Authorization: Bearer dsa_..."`
3. **Claude Duet / Claude ilovasi** (asosiy yo'l): **Connectors → Add custom connector**. Nomi: `Darslik Studiyasi`. URL - saytda kalit yaratilganda ko'rsatilgan manzil:
   `https://tarjima.tishduxtir.com/mcp?token=dsa_...`
   Bu masofaviy (HTTPS) MCP server, xuddi Tish Duxtir va Bident art ulagichlari kabi: kompyuterga hech narsa o'rnatilmaydi.
   Kalit manzil ichida turadi, shuning uchun manzilni hech kimga bermang. Kerak bo'lsa saytda kalitni o'chirib, yangisini yarating.

Keyin Claude'ga oddiy so'z bilan ayting, masalan: "Kutubxonadagi «Implantatsiya 3-dars» videosini boshidan oxirigacha tayyorla".
