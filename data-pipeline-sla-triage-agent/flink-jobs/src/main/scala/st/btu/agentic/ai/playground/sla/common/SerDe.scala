package st.btu.agentic.ai.playground.sla.common

import org.apache.flink.api.common.serialization.{DeserializationSchema, SerializationSchema}
import org.apache.flink.api.common.typeinfo.TypeInformation
import upickle.default.*

import java.nio.charset.StandardCharsets

/** Generic JSON DeserializationSchema using upickle. */
class JsonDeserializationSchema[T: ReadWriter: TypeInformation] extends DeserializationSchema[T]:
  override def deserialize(message: Array[Byte]): T =
    read[T](new String(message, StandardCharsets.UTF_8))

  override def isEndOfStream(nextElement: T): Boolean = false

  override def getProducedType: TypeInformation[T] = summon[TypeInformation[T]]

/** Generic JSON SerializationSchema using upickle. */
class JsonSerializationSchema[T: ReadWriter] extends SerializationSchema[T]:
  override def serialize(element: T): Array[Byte] =
    write(element).getBytes(StandardCharsets.UTF_8)
