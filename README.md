# kafka-hw-2
home work 2

# Classes
 - [KafkaConfig.java](src/main/java/com/example/hw_2/config/KafkaConfig.java) - main class with all kafka streams logic
 - [dto](src/main/java/com/example/hw_2/dto) package with dtos and serdes
 - [BlockedWordsProcessor.java](src/main/java/com/example/hw_2/processors/BlockedWordsProcessor.java) processor for filtering banned words
# Run app
- download repo, branch master
- go to repo folder containing file docker-compose.yml
- make sure that docker daemon is running
- run docker-compose ud -d
- you dont have to create topics manualy, its created in docker-compose.yml is separate stage

# Check app is running
- Go http://localhost:8080/ui to check that kafka cluster is running, topics created, messages are produced and consumed
- or open topic.txt in repo folder and run command to check kafka topics

# Test data
- For test check file [test_script.txt](test_script.txt) where prepared basic script to check functionality