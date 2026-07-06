package com.programacion.taller3.utils;

import org.springframework.ai.document.Document;
import org.springframework.ai.vectorstore.SearchRequest;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.ai.vectorstore.filter.Filter;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class SafeVectorStore implements VectorStore {

    private final VectorStore delegate;

    public SafeVectorStore(VectorStore delegate) {
        this.delegate = delegate;
    }

    @Override
    public void add(List<Document> documents) {
        // Interceptamos los documentos antes de guardarlos
        List<Document> safeDocuments = documents.stream().map(doc -> {

            // Filtramos y limpiamos los metadatos
            Map<String, Object> safeMetadata = doc.getMetadata().entrySet().stream()
                    .collect(Collectors.toMap(
                            Map.Entry::getKey,
                            entry -> {
                                Object value = entry.getValue();
                                if (value == null) return "null";
                                if (value instanceof String || value instanceof Number || value instanceof Boolean || value instanceof List) {
                                    return value;
                                }
                                return value.toString();
                            }
                    ));

            return new Document(doc.getId(), doc.getText(), safeMetadata);

        }).toList();

        this.delegate.add(safeDocuments);
    }


    @Override
    public void delete(List<String> idList) {
        this.delegate.delete(idList);
    }

    @Override
    public void delete(Filter.Expression filterExpression) {
        this.delegate.delete(filterExpression);
    }

    @Override
    public List<Document> similaritySearch(SearchRequest request) {
        return this.delegate.similaritySearch(request);
    }
}