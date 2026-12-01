package org.folio.rest.util;

@FunctionalInterface
interface ThrowingBinaryOperator<T> {
  T apply(T left, T right) throws Exception;
}
