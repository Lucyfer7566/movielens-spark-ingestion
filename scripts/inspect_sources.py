"""Show actual source rows/counts with read-only credentials (no secret output)."""
import json
import os
import mysql.connector
from pymongo import MongoClient
c=mysql.connector.connect(host=os.environ['MYSQL_HOST'],database=os.environ['MYSQL_DATABASE'],user=os.environ['MYSQL_READ_USER'],password=os.environ['MYSQL_READ_PASSWORD'])
m=MongoClient(host=os.environ['MONGO_HOST'],username=os.environ['MONGO_READ_USER'],password=os.environ['MONGO_READ_PASSWORD'],authSource=os.environ['MONGO_DATABASE'])
try:
 q=c.cursor();q.execute('SELECT COUNT(*) FROM movies');movies=q.fetchone()[0]
 q.execute('SELECT movie_id,title FROM movies WHERE movie_id IN (1,2,1076) ORDER BY movie_id');sample=q.fetchall()
 d=m[os.environ['MONGO_DATABASE']]
 print(json.dumps({'mysql_movies':movies,'mongo_ratings':d.ratings.count_documents({}),'movie_samples':sample,'rating_sample':d.ratings.find_one({'user_id':1,'movie_id':1},{'_id':0})},ensure_ascii=False,indent=2))
finally:c.close();m.close()
