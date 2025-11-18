# import sys
# import mr_messages_pb2
# import base64
# import tempfile
# from collections import Counter
# import string

# formatted_words = []

# words = content.split()
# for word in words:
#     #print(f'("{word}", 1)')
#     formatted_words.append(f'("{word}", 1)')
    
# print(formatted_words)

# output_string = "\n".join(formatted_words)
# print(output_string)
    
# temp_file = tempfile.TemporaryFile()
# temp_file.write(output_string.encode('utf-8'))
# temp_file.seek(0)  # Rewind to the beginning to read



# content = temp_file.read().decode('utf-8')
    

# print(input)

# word_counts = Counter()
# for key, value in words:
#     word_counts[key] += value
# emit_word_counts = list(word_counts)
# print(emit_word_counts)

def mapper(content):
    word_list = []
    words = content.lower().split()
    for word in words:
        cleaned_word = word.strip(string.punctuation)
        if cleaned_word:
            word_list.append((cleaned_word, 1))
            # print(cleaned_word, hash(cleaned_word) % 2)         
    return (word_list)

def reducer(content):  
    word_counts = {}
    lines = content
        
    for line in lines:
        if line.strip(): 
            word, count = line.strip().split('\t')
            word_counts[word] = word_counts.get(word, 0) + int(count)
            
    return word_counts
