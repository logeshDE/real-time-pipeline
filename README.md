cd ~/real-time-pipeline

git init
git branch -M main

nano .gitignore
# save file

git add .
git commit -m "Initial commit for real-time pipeline project"

git remote add origin https://github.com/<your-username>/real-time-pipeline.git
git push -u origin main
