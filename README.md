# Scrum Master — Frontend + Backend Notifications Demo

## What this project does
- Simple personal HTML page (About me, schedule, contact form)
- Real-time notifications via Socket.IO (browser-to-browser)
- Email notifications via Nodemailer (send to your Gmail)
- SQLite persistence of notifications (queue & history)
- Safe defaults for local development

## Setup (local)
1. Clone or copy files into a folder, e.g. `scrum_master/`
2. `cd scrum_master`
3. `npm init -y`
4. Install dependencies:
   ```bash
   npm install express socket.io nodemailer sqlite3 cors dotenv helmet express-rate-limit winston
