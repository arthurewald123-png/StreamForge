---
title: Radar do Chat
emoji: 📈
colorFrom: yellow
colorTo: blue
sdk: docker
app_port: 7860
pinned: false
---

# Radar do Chat

Cole o link de uma live do YouTube que já terminou. O servidor baixa o chat, conta as mensagens por minuto, acha os picos e uma IA (Google Gemini) sugere cortes para cada rede social. As análises ficam num histórico.

Configuração: em Settings > Variables and secrets, crie o secret `GEMINI_API_KEY` com uma chave do Google AI Studio.
