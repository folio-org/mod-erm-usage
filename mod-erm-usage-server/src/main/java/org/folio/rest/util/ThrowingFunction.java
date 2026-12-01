package org.folio.rest.util;

@FunctionalInterface
interface ThrowingFunction<T, R> {
  R apply(T t) throws Exception;
}
