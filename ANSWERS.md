# Spark SQL – Simpsons Dataset – Answers

Environment: PySpark (pip) on Windows, JDK 21, Python 3.13, Jupyter Notebook.
Full code and outputs: `simpsons_sparksql.ipynb`.

## Tables used

```python
df_lines = (spark.read.format("csv").option("header", "true")
            .load("C:/pyspark/simpsons/simpsons_script_lines.csv"))
df_lines.createOrReplaceTempView("lines_table")

df_locations = (spark.read.format("csv").option("header", "true")
                .load("C:/pyspark/simpsons/simpsons_locations.csv"))
df_locations.createOrReplaceTempView("locations_table")

df_episodes = (spark.read.format("csv").option("header", "true")
               .load("C:/pyspark/simpsons/simpsons_episodes.csv"))
df_episodes.createOrReplaceTempView("episodes_table")

df_characters = (spark.read.format("csv").option("header", "true")
                 .load("C:/pyspark/simpsons/simpsons_characters.csv"))
df_characters.createOrReplaceTempView("characters_table")
```

Note: all columns are loaded as `string`, so numeric columns are converted with `try_cast` wherever they are sorted, averaged or summed.

---

## Q1 – First 50 locations containing "Springfield" (case-insensitive)

```python
spark.sql("""
    SELECT id, name
    FROM locations_table
    WHERE lower(name) LIKE '%springfield%'
    ORDER BY try_cast(id AS INT)
""").show(50, False)
```

```
+---+-----------------------------------------------+
|id |name                                           |
+---+-----------------------------------------------+
|3  |Springfield Elementary School                  |
|8  |Springfield Mall                               |
|10 |Springfield Nuclear Power Plant                |
|20 |Springfield Downs Dog Track                    |
|21 |SPRINGFIELD DOWNS                              |
|23 |SPRINGFIELD DOWN                               |
|24 |SPRINGFIELD DOWNS PARKING LOT                  |
|26 |Springfield Elementary School Playground       |
|48 |Springfield Town Hall                          |
|76 |Springfield Elementary School Hallway          |
|77 |Springfield Elementary School Cafeteria        |
|79 |Springfield Retirement Castle                  |
|80 |Grampa's Room at Springfield Retirement Castle |
|90 |Springfield Library                            |
|103|Springfield Elementary School Yard             |
|131|First Church of Springfield                    |
|156|Springfield Elementary School Library          |
|176|Springfield Airport                            |
|192|Springfield Police Station                     |
|193|Springfield Courthouse Steps                   |
|195|Springfield High School Football Field         |
|209|Springfield County                             |
|216|Springfield                                    |
|250|Lake Springfield                               |
|251|TOP OF MOUNT SPRINGFIELD                       |
|256|Springfield Plasma Center                      |
|261|Springfield Speedway                           |
|264|Springfield General Hospital                   |
|270|Springfield Street                             |
|271|Springfield Gorge                              |
|272|SPRINGFIELD HOSPITAL HALLWAY                   |
|274|Springfield Elementary School Grounds          |
|282|Springfield Museum                             |
|288|DREAMLIKE SUBURBAN SPRINGFIELD STREET          |
|307|Springfield High School                        |
|316|Springfield High School Gym                    |
|327|SPRINGFIELD REVOLVING RESTAURANT               |
|330|SPRINGFIELD JEWELRY STORE                      |
|346|SPRINGFIELD STARDUST BALLROOM                  |
|364|SPRINGFIELD COMMUNITY COLLEGE REGISTRATION     |
|370|SPRINGFIELD ART MUSEUM                         |
|387|Springfield Convention Center                  |
|391|Springfield Bank                               |
|409|SPRINGFIELD JAIL                               |
|412|Springfield National Forest                    |
|442|Springfield Elementary School Bus Stop         |
|449|Downtown Springfield                           |
|451|Springfield Prison                             |
|453|SPRINGFIELD COUNTY JAIL                        |
|459|RANDOM SHOTS OF SPRINGFIELD NUCLEAR POWER PLANT|
+---+-----------------------------------------------+
only showing top 50 rows
```

Notes: `lower()` makes the match case-insensitive (upper-case names such as `SPRINGFIELD DOWNS` are included). "First" is defined by ordering on the location id.

---

## Q2 – 20 quotes from any location with "Jerusalem" in its name (using JOIN)

```python
spark.sql("""
    SELECT l.raw_character_text AS speaker,
           l.spoken_words      AS quote,
           loc.name            AS location
    FROM lines_table l
    JOIN locations_table loc
      ON l.location_id = loc.id
    WHERE lower(loc.name) LIKE '%jerusalem%'
      AND l.speaking_line = 'true'
    ORDER BY try_cast(l.episode_id AS INT), try_cast(l.number AS INT)
    LIMIT 20
""").show(20, False)
```

```
+---------------------+-------------------------------------------------------------------------------------------------------------------------------------------+----------------------+
|speaker              |quote                                                                                                                                      |location              |
+---------------------+-------------------------------------------------------------------------------------------------------------------------------------------+----------------------+
|Bart Simpson         |I'm bored. Send in my jester.                                                                                                              |JERUSALEM ROYAL PALACE|
|Krusty the Clown     |Hey, hey, King David! Ha, ha, how ya doin'? Now I'm not saying Jezebel's easy, but before she moved to Sodom, it was known for its pottery.|JERUSALEM ROYAL PALACE|
|Bart Simpson         |What else you got?                                                                                                                         |JERUSALEM ROYAL PALACE|
|Krusty the Clown     |Ahh... yeah... well, wait a minute, I got somethin' on the Canaanites. They are so stupid.                                                 |JERUSALEM ROYAL PALACE|
|Bart Simpson         |Methuselah, my oldest friend. Who did this to you?                                                                                         |JERUSALEM ROYAL PALACE|
|Methuselah Grampa    |It was... Goliath.                                                                                                                         |JERUSALEM ROYAL PALACE|
|Bart Simpson         |But Goliath is dead. I smote him myself. I smoted him good.                                                                                |JERUSALEM ROYAL PALACE|
|Methuselah Grampa    |No, it was his son, Goliath Two.                                                                                                           |JERUSALEM ROYAL PALACE|
|Bart Simpson         |Nooo... Goliath Two is gonna pay. And this time it's biblical.                                                                             |JERUSALEM ROYAL PALACE|
|Bart Simpson         |Quiet, you.                                                                                                                                |Jerusalem             |
|Santa's Little Helper|Oh, you've gotten pretty fat, Davey...                                                                                                     |Jerusalem             |
|Goliath/nelson       |Let's get it on...                                                                                                                         |Jerusalem             |
|Santa's Little Helper|See ya later, Davey.                                                                                                                       |Jerusalem             |
|Bart Simpson         |You killed my best friend.                                                                                                                 |Jerusalem             |
|Goliath/nelson       |You killed my father. Who was like a best friend.                                                                                          |Jerusalem             |
|Bart Simpson         |All I need is my trusty sling and one good hard...                                                                                         |Jerusalem             |
|Bart Simpson         |Say, how's tomorrow for you?                                                                                                               |Jerusalem             |
|Bart Simpson         |What say you now, Goliath? Without your precious hair, you no longer possess your fantastic strength!                                      |Jerusalem             |
|Goliath/nelson       |That's Samson, idiot.                                                                                                                      |Jerusalem             |
|Goliath/nelson       |Let my proclamation go out across the land: Haw haw!                                                                                       |Jerusalem             |
+---------------------+-------------------------------------------------------------------------------------------------------------------------------------------+----------------------+
```

Notes: the JOIN to `locations_table` filters on the canonical location name, and the case-insensitive `LIKE` matched two locations (`JERUSALEM ROYAL PALACE` and `Jerusalem`). Only spoken lines are counted as quotes (`speaking_line = 'true'`), which excludes stage directions.

---

## Q3 – Top 20 locations by number of spoken lines (GROUP BY)

```python
spark.sql("""
    SELECT loc.name AS location,
           count(*) AS lines_count
    FROM lines_table l
    JOIN locations_table loc
      ON l.location_id = loc.id
    WHERE l.speaking_line = 'true'
    GROUP BY loc.id, loc.name
    ORDER BY lines_count DESC
    LIMIT 20
""").show(20, False)
```

```
+-------------------------------+-----------+
|location                       |lines_count|
+-------------------------------+-----------+
|Simpson Home                   |29668      |
|Springfield Elementary School  |5874       |
|Moe's Tavern                   |3937       |
|Springfield Nuclear Power Plant|2989       |
|Kwik-E-Mart                    |1234       |
|Simpson Living Room            |1148       |
|First Church of Springfield    |1132       |
|Springfield Street             |1024       |
|Simpson Car                    |982        |
|Springfield                    |981        |
|Flanders Home                  |970        |
|Springfield Town Hall          |922        |
|Springfield Retirement Castle  |876        |
|Street                         |857        |
|Burns Manor                    |827        |
|Courtroom                      |700        |
|Springfield Mall               |685        |
|Simpson Kitchen                |677        |
|Bart's Treehouse               |642        |
|Bart's Bedroom                 |606        |
+-------------------------------+-----------+
```

Notes: grouping by location id (not by the raw location text) ensures each location is counted once. Only spoken lines are counted, as the question asks for "lines spoken". The dataset lists some rooms of the Simpson house (Living Room, Kitchen) as separate locations from `Simpson Home`.

---

## Q4 – Seasons by average IMDB rating (highest to lowest)

```python
spark.sql("""
    SELECT try_cast(season AS INT)                          AS season,
           count(*)                                         AS episodes,
           round(avg(try_cast(imdb_rating AS DOUBLE)), 2)   AS avg_rating
    FROM episodes_table
    WHERE try_cast(season AS INT) IS NOT NULL
    GROUP BY try_cast(season AS INT)
    ORDER BY avg_rating DESC
""").show(50, False)
```

```
+------+--------+----------+
|season|episodes|avg_rating|
+------+--------+----------+
|5     |22      |8.34      |
|7     |25      |8.32      |
|6     |25      |8.31      |
|4     |22      |8.27      |
|8     |25      |8.22      |
|3     |24      |8.15      |
|2     |22      |8.04      |
|9     |25      |7.84      |
|1     |13      |7.81      |
|10    |23      |7.57      |
|12    |21      |7.36      |
|11    |22      |7.29      |
|13    |22      |7.14      |
|14    |22      |7.08      |
|15    |22      |7.05      |
|16    |21      |7.04      |
|18    |22      |7.0       |
|19    |20      |6.94      |
|20    |21      |6.9       |
|17    |22      |6.86      |
|25    |22      |6.83      |
|21    |23      |6.82      |
|23    |22      |6.81      |
|22    |22      |6.8       |
|27    |22      |6.79      |
|24    |22      |6.78      |
|26    |22      |6.7       |
|28    |4       |6.6       |
+------+--------+----------+
```

Notes: `season` and `imdb_rating` are strings in the CSV, so both are cast before grouping and averaging. Season 5 has the highest average (8.34), and seasons 2–8 take the top seven places. Season 28 has only 4 episodes because the dataset was collected mid-season, so its average is less reliable.

---

## Additional question – In how many episodes does Sideshow Bob speak?

Step 1: check how the character appears in the data.

```python
spark.sql("""
    SELECT id, name
    FROM characters_table
    WHERE lower(name) LIKE '%sideshow bob%'
""").show(truncate=False)
```

```
+----+---------------------+
|id  |name                 |
+----+---------------------+
|153 |Sideshow Bob         |
|2188|Sideshow Bob's Brain |
|3256|GHOSTLY SIDESHOW BOB |
|5057|Sideshow Bob's Mother|
|5058|Sideshow Bob's Father|
+----+---------------------+
```

Step 2: count distinct episodes with an exact name match.

```python
spark.sql("""
    SELECT c.name                        AS character,
           count(DISTINCT l.episode_id)  AS episodes
    FROM lines_table l
    JOIN characters_table c
      ON l.character_id = c.id
    WHERE lower(c.name) = 'sideshow bob'
      AND l.speaking_line = 'true'
    GROUP BY c.name
""").show(truncate=False)
```

```
+------------+--------+
|character   |episodes|
+------------+--------+
|Sideshow Bob|17      |
+------------+--------+
```

Notes: five characters contain "Sideshow Bob" in their name, so an exact match is used to exclude his parents, his brain and his ghost. `count(DISTINCT episode_id)` counts episodes, not dialogue lines. The result covers only episodes where he has a spoken line, not silent appearances.
