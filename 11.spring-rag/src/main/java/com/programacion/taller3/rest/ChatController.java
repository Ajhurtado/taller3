package com.programacion.taller3.rest;

import com.programacion.taller3.utils.SafeVectorStore;
import org.apache.camel.spi.RestConfiguration;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.client.advisor.MessageChatMemoryAdvisor;
import org.springframework.ai.chat.client.advisor.SimpleLoggerAdvisor;
import org.springframework.ai.chat.client.advisor.vectorstore.QuestionAnswerAdvisor;
import org.springframework.ai.chat.client.advisor.vectorstore.VectorStoreChatMemoryAdvisor;
import org.springframework.ai.chat.memory.ChatMemory;
import org.springframework.ai.document.Document;
import org.springframework.ai.vectorstore.SearchRequest;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

@RestController
public class ChatController {

    private final ChatClient chatClient;
    private final RestConfiguration configuration;
    private final ChatMemory chatMemory;

    @Value("classpath:/prompts/systemPrompt.st")
    Resource systemPrompt;

    @Autowired
    VectorStore vectorStore;


    public ChatController(ChatClient.Builder builder, RestConfiguration configuration, ChatMemory chatMemory){
        this.chatMemory = chatMemory;
        this.chatClient = builder
                .defaultAdvisors(
                        // Esto es para imprimri el log de peticiones
                        new SimpleLoggerAdvisor()
                )
                .build();
        this.configuration = configuration;

    }
    private  String searchDocuemnts (String query){
        var request = SearchRequest.builder()
                .query(query)
                .topK(3)
                .build();

        var documents = vectorStore.similaritySearch(request);

        return  documents.stream()
                .map(Document::getText)
                .reduce("", (a, b) -> a+ System.lineSeparator() + b)
                .trim();

    }


    @PostMapping(path = "/api/chat", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> streamChat(@RequestBody ChatRequest request) {

        var message = request.message();
        var conversationId = request.conversationId() != null ? request.conversationId() : "default";

        if (message == null || message.isBlank()) {
            throw new IllegalArgumentException("El mensaje no puede estar vacío");
        }

        var qaAdvisor = QuestionAnswerAdvisor.builder(vectorStore)
                .searchRequest(
                        SearchRequest.builder()
                                .query(message)
                                .topK(6)
                                .filterExpression("categoria == 'documento'")
                                .build()
                )
                .build();


        var safeVectorStore = new SafeVectorStore(vectorStore);
        var vectorMemoryAdvisor = VectorStoreChatMemoryAdvisor.builder(safeVectorStore).build();

        Flux<ServerSentEvent<String>> tokens = chatClient.prompt()
                .user(message)
                .advisors(qaAdvisor, vectorMemoryAdvisor) // Usamos ambos Advisors
                .advisors(a -> a.param(ChatMemory.CONVERSATION_ID, conversationId))
                .stream()
                .content()
                .map(chunk -> ServerSentEvent.<String>builder()
                        .event("token")
                        .data(Base64.getEncoder().encodeToString(chunk.getBytes(StandardCharsets.UTF_8)))
                        .build()
                );

        Flux<ServerSentEvent<String>> done = Flux.just(
                ServerSentEvent.<String>builder()
                        .event("done")
                        .data("[DONE]")
                        .build()
        );

        return tokens.concatWith(done)
                .onErrorResume(error -> Flux.just(
                                ServerSentEvent.<String>builder()
                                        .event("error")
                                        .data(error.getMessage())
                                        .build()
                        )
                );
    }

}
